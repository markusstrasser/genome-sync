# genome-sync

Get your report, supporting files and original reads. Run **`genome-sync`** whenever you want to check for updates.

## First download

**Using an agent?** Copy only the setup paragraph from your invitation. The [agent setup guide](AGENT_SETUP.md) covers verification and installation. Keep the code for your own terminal.

The pilot targets Apple silicon Macs, Ubuntu 24.04 and Ubuntu on Windows via WSL2. It requires a published release for your platform and a private B2 invitation bucket. The packages include Python and B2. You don’t need uv or a B2 account. Native Windows and Git Bash are unsupported.

1. Follow the link in your invitation to the [official GitHub releases](https://github.com/markusstrasser/genome-sync/releases). Follow the [package checks](AGENT_SETUP.md#verify-before-installing) before installing. If anything differs, contact the sender.
2. Open Terminal or Ubuntu and run `genome-sync`. On Linux without a desktop keyring use [`genome-sync --unlock`](AGENT_SETUP.md#hand-the-terminal-back) each time. Paste the full code from `GS1.` through `.END` on one line at **Activation code (hidden)** and press Return. Nothing appears while you paste. Keep the code out of commands, chats and agent prompts.
3. Choose a new, private local folder with enough space. The preview shows what is available, how much to download and the estimated free space needed. Press Return for everything, **R** for results only or **N** to cancel. With little space, Return cancels. You can run the same command again to resume.
4. Open the report shown at the end. Use `START_HERE.md` to find evidence and original files. Only give an agent access if you want it to read your data.

**Anyone with the code can activate until the deadline in your email**, even after you use it. The default window is 72 hours. Your system credential store saves access so you can keep syncing after the code expires. Synthoria and the storage provider can access the hosted copy. The files on your computer are sensitive. Avoid shared or cloud-synced folders unless you intend to share them.

## Later visits

Run `genome-sync` again. If you used `--unlock`, keep it before any command, for example `genome-sync --unlock activate` for a replacement invitation. The first download sets the baseline. Updates reuse matching verified files and fetch missing or changed files. A changed file can require a full download. Review the current report even when an agent has already downloaded an update. The change list can cover only the previous release. After a gap, review earlier answers against the current report.

If a transfer stops, rerun the command and choose the same folder. If prompted again, reuse the code before the deadline or ask the sender for a replacement. If you suspect someone else read the invitation or you've lost a device, contact the sender directly so they can revoke access. With a replacement invitation, run `genome-sync activate` and use the hidden prompt. You can keep verified local files. Everyone who used the same code shares that access.

For a preview use `genome-sync --dry-run`. This writes no withdrawal records. For a one-time section choice use `genome-sync sync --only results` or `genome-sync sync --only lab`. A lab-only check cannot refresh your report. The client uses four concurrent downloads by default. `--jobs N` supports 1 to 16.

See [operator instructions and email template](docs/INVITATIONS.md) for building, issuing and testing invitations. Source users need Python 3.12 or newer and uv. Use a local POSIX filesystem with advisory locks, atomic rename and directory fsync.

## Read the report

Open `START_HERE.md` at the destination. It links to the current report, the evidence for each active assay and verified lab folders.

| Path | Contents |
| --- | --- |
| `labs/<assay>/` | Original lab data and its inventory |
| `results/donor_report.txt` | Current view of the supplied reports, when available |
| `results/<assay>/<install_id>/` | Original report and evidence for a specific release |
| `sources/papers/<sha256>.pdf` | Shared paper, stored once |
| `sources/documents/<sha256>/<name>` | Shared reference file, stored once |

Each report section gives its assay scope, sample, generation, withdrawal date and SHA-256 digests for the manifest and original text. A paired release with identical verified manifest and report bytes appears once. Separate releases remain separate sections, even for the same sample ID. Installing two assays together establishes no biological match or combined conclusion.

Long reads can carry one signed report from both assays in the folder `combined` of their release. It names the two releases that it was made from. The client checks its signature, its files, that it lies in the long reads that it names and that its table answers at least one question. While the active short reads are the ones that it names too, it stands in `results/donor_report.txt` in place of the two single reports, which stay in their release folders. Newer or withdrawn short reads put it out of view, and so does a second report of both assays from other long reads. The current report then says why.

If supplied, `sources.tsv` and `missing.txt` sit beside the original report. Read `local_file` from the destination root. Resolve relative links from the table's directory. A citation or copy provides context and cannot override a withheld result.

## Query an active assay

The selector in `.genome-manifest.json` names active assays. Use the assay ID supplied by the publisher. Before every SELECT the reader checks release and withdrawal controls for the configured destination. It downloads and verifies changes before answering. A known unverified update blocks answers until verification succeeds. An interrupted check blocks nothing if the listing showed no new release or control. A change during SQL discards the buffered answer.

For each `rows = reader.query(sql)`, read `rows.freshness`. Include its `warning` on every offline answer, even for zero rows. It shows the last successful results check, or says when the time is unknown. An empty hosted prefix leaves the verified local copy usable. A partial listing fails verification. Known withdrawals continue to apply. The `changes` list covers every release, withdrawal, correction and minimum generation change since the preceding successful query on this destination. An open reader also hears every change since its own last answer. The first answer establishes that baseline. No SQL or row values are stored for the comparison.

`rows.freshness["caveats"]` holds signed caveats for marked claim IDs in SQL, parameters or rows. A null `claim_id` is a reminder to select IDs and caveats before quoting doses. The reader cannot trace arbitrary SQL expressions back to claims. The unsigned catalog has no signed caveats. The reader refuses a signed claims table without the column.

Use one query at a time per reader. A concurrent query on the same reader is refused.

The CLI accepts one SELECT on standard input and returns JSON with `freshness` and `rows`. Use `genome-sync query DIRECTORY ASSAY`, add `--catalog` for the exploratory database or `--hifi ASSAY` to pair a short-read assay with HiFi. `genome-sync query DIRECTORY combined` asks the report of both assays. Local verification and repair commands remain offline.

```python
from genome_sync.reader import Reader

root = "/absolute/path/to/donor"
with Reader(root, "shortread") as reader:
    [answers] = reader.query("""
        SELECT ARRAY(SELECT struct_pack(*COLUMNS(*)) FROM (
                   SELECT table_name FROM information_schema.tables ORDER BY table_name
               )) AS tables,
               ARRAY(SELECT struct_pack(*COLUMNS(*)) FROM (
                   SELECT status, count(*) AS n FROM claims GROUP BY status ORDER BY status
               )) AS counts
    """)
    tables, counts = answers["tables"], answers["counts"]
```

Use one SELECT for independent questions to share verification. Each named array holds a list of row dictionaries and can be empty. Use `struct_pack(*COLUMNS(*))` to keep every field even when a column name would shadow a table alias. Give inner columns distinct aliases because DuckDB can rename duplicates. Use separate calls when the next query depends on the previous answer.

Keep results small with filters, aggregates and an explicit ORDER BY and LIMIT inside each array. DuckDB materializes an array before the reader can check its size. The reader refuses results over 100,000 records including nested dictionaries, or over 64 MiB summed across the UTF-8 representations of row dictionaries. The reader checks the install and local withdrawal journal before and after SQL, including failed statements. It returns all rows together or refuses the query. Allow temporary space for private copies of the attached databases and indexed Parquet files.

Check scope, evidence, missingness, dependencies and withdrawal status before citing any claim. A missing measurement cannot establish a negative finding.

## Look up a gene, medication or interval

`DonorView` and `Reader` are two names for the same reader. The CLI, Python reader and `PairedReader` all install these temporary table macros. Dossiers omit mirror views and collapse exact duplicates within each source and assay. Query the attached tables directly for raw rows.

```python
from genome_sync.reader import DonorView

with DonorView(root, "shortread") as view:  # or "combined" for the current report
    gene = view.query("SELECT * FROM gene_dossier(?)", ["HFE"])
    drug = view.query("SELECT * FROM medication_dossier(?)", ["clopidogrel"])
    site = view.query("SELECT * FROM coverage_at(?, ?, ?)", ["chr6", 26092913, 26092913])
```

| Positional call | Matching rule |
| --- | --- |
| `gene_dossier(gene_name)` | Case-insensitive whole gene symbols, including gene lists, annotated alleles, linked claims, transcript IDs and named caller regions. Combined cases and signed claims precede caller and exploratory evidence. Callable span counts are grouped by assay and state. |
| `medication_dossier(drug_name)` | Case-insensitive literal substring. Returns matching drug claims, guidance and medication evidence first, then linked diplotypes, private loss-of-function claims and StarPhase calls. Follows required genes even when the link is refused. |
| `coverage_at(chrom, start_pos, end_pos)` | Exact contig name and **1-based inclusive** bounds. Equal endpoints ask about one base. Returned `start0` and `end0` are zero-based and half-open. |
| `unavailable_sources()` | Returns the reasons for missing inputs from each assay's `agent_index.json` and any optional catalog failure. |

Read `assay`, `layer`, `source_db` and `source_table` together. The `evidence` JSON preserves source-specific fields such as allele pairs, activity scores, depth, conflicts and dependency IDs. A source can appear in several projections. Read `status`, `reason`, `refusal`, `is_withdrawn`, `caveat` and `trap_warning` with each row. Only quote signed values from the answers layer with `status='value'` and `is_withdrawn=false`. A withdrawal can leave historical genotypes in raw tables. The macros flag withdrawn calls and withhold their payloads. Never use a raw call to fill a refusal.

`coverage_state` describes the source interval. `covered_ref` denotes a positive callable reference span or a zero-copy site answer for the specified allele. A depth count, a block or a callable gene target alone cannot establish that answer. Keep overlapping observations separate. A `reader` row marked `missing` identifies an assay without a match or an interval without an explicit state. A missing row, an uncovered or blind interval and a refusal each leave the question open.

For structural calls the reader uses the compiler's bounds where available and fills missing bounds from the caller's VCF coordinates. Either end of a breakend can match. The returned interval identifies the matching end and the JSON retains both original locations. A row marked `unplaced` warns that neither location could be resolved. It appears even when overlap is unknown and cannot establish coverage or a gene match. Withdrawing a site call does not withdraw a separate deletion that spans it.

Discover the available relations in `information_schema.tables`. Unsealed tables come only from indexed, verified Parquet copies. Allow temporary disk space for a private DuckDB copy of those tables. The reader opens it read-only under the `memory` name and removes it when the session closes. User SQL cannot open files.

| Session | Signed answers | Optional donor catalogs | Optional unsealed evidence |
| --- | --- | --- | --- |
| One assay | `answers.main` | `donor.main` | `memory.unsealed` |
| Combined or paired | `sr_answers.main`, `hifi_answers.main` | `sr.main`, `hifi.main` | `memory.sr_unsealed`, `memory.hifi_unsealed` |

The unique current report is available as `combined.main` when it names both selected releases. A paired session still requires its own fingerprint match. With single-assay HiFi lab options, use the HiFi names in the second row. To make the single-assay catalog the default for unqualified table names, open it explicitly.

```python
with Reader(root, "shortread", database="donor.duckdb") as catalog:
    relations = catalog.query("SELECT table_name FROM information_schema.tables")
```

The catalog and `agent_index.json` are unsigned. Treat them as evidence and navigation. They cannot override a refusal or establish a signed result. The client checks the sample and the supplied callset digest. After a withdrawal it requires a rebuilt catalog bound to the current store, knowledge release and journal. Directly opened files are historical snapshots.

When the single-assay default reader cannot validate the optional catalog, signed answers remain available. The macros return a row with `source_db='donor'`, `status='unavailable'` and the reason. Opening the catalog explicitly or using a paired or combined session still requires valid catalogs.

## Ask the report of both assays

If `START_HERE.md` has the section "One answer from both assays", start with the lookup macros above in a `combined` session. For a closer look at a combined case, join the `answers` table to the signed claims behind it. A claim ID is NULL where that assay signed no answer to the question. That also happens where the assays differ.

```python
with Reader(root, "combined") as both:
    rows = both.query("""
        SELECT a.question, a.case_number, a.because,
               a.sr_claim, s.status AS sr_status, s.reason AS sr_reason, s.is_withdrawn AS sr_withdrawn,
               s.payload_json AS sr_answer, s.caveat AS sr_caveat,
               a.hifi_claim, h.status AS hifi_status, h.reason AS hifi_reason, h.is_withdrawn AS hifi_withdrawn,
               h.payload_json AS hifi_answer, h.caveat AS hifi_caveat
        FROM answers a
        LEFT JOIN sr_answers.main.claims s ON s.claim_id = a.sr_claim
        LEFT JOIN hifi_answers.main.claims h ON h.claim_id = a.hifi_claim
        WHERE a.case_number = 3
    """)
```

| `case_number` | Meaning |
| --- | --- |
| 0 | Withheld |
| 1 | A finding |
| 2 | Left open |
| 3 | The assays differ |
| 4 | One assay alone |
| 5 | Another change in each |
| 6 | Covered together |
| 7 | Both the same, also if neither read it. One signed answer or both can still be refused or missing |

The case is no signed status, so read both statuses, reasons and withdrawn flags. `because` lists the reasons. Never settle a case by choosing one assay. Agreement of two assays is no confirmation, because they share a reference genome and a caller. What the table lacks stands only in the single assays.

The reader opens the table only while both named releases are active and no second report of both assays stands beside it. Otherwise it withholds the rows and says which of the two is the case. It checks this choice, both releases and the table before and after every SELECT, and `rows.freshness["answers_sha256"]` names all three files. There is no `combined` catalog, and `local verify` takes one assay at a time.

## Query short reads and HiFi together

When the active SR and HiFi releases each include a native catalog, try a paired read. Supply the two assay IDs shown in `START_HERE.md`.

```python
from genome_sync.reader import PairedReader

with PairedReader(root, sr="shortread", hifi="hifi") as pair:
    [result] = pair.query("""
        SELECT (SELECT struct_pack(*COLUMNS(*)) FROM pair_identity) AS match_evidence,
               (SELECT count(*) FROM sr_answers.main.claims) AS sr_claims,
               (SELECT count(*) FROM hifi_answers.main.claims) AS hifi_claims,
               ARRAY(SELECT table_name FROM information_schema.tables
                     WHERE table_catalog = 'temp' ORDER BY table_name) AS lookups
    """)
```

The reader opens one DuckDB session after checking both releases and comparing their genetic fingerprints. A matching label cannot substitute for a match. Insufficient evidence or disagreement blocks the paired session. Query each assay separately in that case.

Inspect `pair_sites` to see each panel position, including a missing dose on either assay. A match compares the callsets only. It cannot resolve a missing alignment check. The reader refuses a reported sample swap or withdrawn identity control on either assay.

### Compare the two assays

Keep one verified session open for related queries. Each query checks the active releases and withdrawals before returning rows. The reader uses private, independently hashed snapshots. It can clone files on the same APFS volume and stream them elsewhere.

Within that session, find the genes where each assay covers a gap in the other.

```sql
SELECT gene, target, sr_only, hifi_only, neither_callable,
       sr_result, sr_reason, sr_refused_by, hifi_result, hifi_reason, hifi_refused_by
FROM pair_screens
WHERE coverage_reason IS NULL AND sr_only > 0 AND hifi_only > 0
ORDER BY neither_callable, gene
```

- `pair_screens` checks that both coding and splice targets cover the same bases. A missing, withdrawn or incompatible scope leaves counts null and supplies a `coverage_reason`. Keep the two screen decisions and their evidence keys separate.
- `pair_scope_intervals` shows the zero-based, half-open segments and whether each assay called them, was blind or left them uncovered. The counts measure territory within each gene. Overlapping genes can count the same genomic position.
- `pair_site_calls` aligns exact alleles from signed site claims. Use `WHERE dosage_disagrees` for conflicting known doses. Missing or refused calls yield null doses and a null comparison. Quote `sr_caveat` and `hifi_caveat` with each count. In duplicated sequence both assays can make the same mistake, so agreement does not confirm a marked count. Match each arm’s claim ID against the corresponding screen inputs to trace a result. The one-based `allele_key` and zero-based `start0` denote the same position.

All three comparisons are exploratory and unsigned. Neither complementary base coverage nor the other assay's result ever closes an open screen or settles a withheld finding. Keep both signed results separate, inspect `sr_reason`, `hifi_reason` and the corresponding `refused_by` lists for each assay's limits, and use `combined/answers.duckdb` (`Reader(root, "combined")` or `genome-sync query DIRECTORY combined`) as the one combined answer when installed. The comparison cannot settle a disputed variant, rule out disease or assess a missing alignment.

The fixed [GRCh38 panel](src/genome_sync/pair_panel.tsv) has 1,294 SNVs from the [gnomAD AF release](https://storage.googleapis.com/gatk-best-practices/somatic-hg38/af-only-gnomad.hg38.vcf.gz) used by the engine's 26-window identity pilot. Each row pairs a one-based allele key with its ALT frequency. Within each 300 kb window, exclude positions with multiple records. Keep the first PASS biallelic SNV with ALT frequency from 0.25 through 0.75 per 5 kb bin aligned to the chromosome start. The windows begin at the following zero-based positions in kilobases.

```text
chr1   55000 155990   chr2 47300   chr3 15500   chr4 30000
chr5   70000          chr6 26000 31200          chr7 5850
chr8   30000          chr9 30000   chr10 43000  chr11 30000
chr12  30000          chr13 32200  chr14 30000  chr15 30000
chr16  30000          chr17 42900  chr18 30000  chr19 44800
chr20  10700 30200 61700           chr21 33400  chr22 42000
```

A zero requires a callable, unoccupied reference span. An ALT requires an admitted standalone diploid call with GQ at least 30 and depth at least 12. Missing, ambiguous and reused observations do not count. Both assays must supply a usable call at more than half the fixed panel, with at least ten concordances in each dosage class. This guards against two variant-only files agreeing just at shared heterozygotes. The engine's shared fingerprint model compares agreement against related and unrelated samples, requires broad coverage and limits discordance. Its likelihood threshold is a model parameter. Accuracy remains unmeasured.

The attached `sr` and `hifi` catalogs are exploratory. The signed claims remain separate in `sr_answers.main.claims` and `hifi_answers.main.claims`. Keep each claim's status, assay and manifest together. Matching a sample cannot transfer permissions, results or accuracy estimates.

Temporary views `hifi_allele_context`, `hifi_allele_scores`, `hifi_variant_reports`, `hifi_population_context` and `hifi_markers` join standalone carried HiFi alleles to exact GRCh38 reference rows when the corresponding pack is available. `reference_table` names the HiFi pack if supplied, otherwise the SR pack. `has_reference_row` means only an exact key match. Fields may be missing, filtered or refused. Quote `hifi_caveat` with every `hifi_zygosity`. A hit establishes neither a matching SR genotype nor a signed finding. Treat a missing row as unknown. Count distinct `allele_key` values since one allele can have many rows.

Allow temporary space for private copies of both catalogs and both answer databases. They close with the session. The reader checks both installs and withdrawals before and after every SELECT. When a release changes, the reader reopens the pair and compares the fingerprints again.

## Inspect HiFi lab files

An engine-published HiFi `labs/<assay>/` folder normally delivers only the original read alignment and index files (for example `reads.bam` + `reads.bam.bai`, or `reads.cram` + `reads.cram.crai` with `reference.txt` naming the pinned GRCh38 FASTA). Inspect those files directly with `samtools` or `pysam`, and run `genome-sync sync --only lab` to verify or restore them.

Only when the installed HiFi `labs/<assay>/lab_manifest.json` also includes a single provider `.g.vcf.gz` whose digest matches the active HiFi `calls_sha256` (shown by an `Inspect HiFi lab records` section in `START_HERE.md`) can you pass `hifi_windows`, `hifi_genes=True`, or `hifi_tables=True` to `PairedReader` or to `Reader(root, "hifi", database="donor.duckdb", ...)`. On a reads-only HiFi lab folder those options refuse with a callset mismatch because no provider `.g.vcf.gz` is present.

### Inspect regional HiFi provider records

With matching HiFi results and a provider-call HiFi lab section containing that `.g.vcf.gz`, pass `hifi_windows` to `PairedReader` or
to `Reader(root, "hifi", database="donor.duckdb", hifi_windows=windows)`. Use
the actual assay IDs from `START_HERE.md`. The example requests one GRCh38 base
and checks a structural call that could start upstream of the site.

```python
from genome_sync.reader import PairedReader

windows = [("chr19", 53015152, 53015153)]
with PairedReader(root, sr="shortread", hifi="hifi", hifi_windows=windows) as pair:
    tracks = pair.query("SELECT track, status, row_count FROM hifi_lab_sources")
    events = pair.query("""
        SELECT p.verdict, r.source, r.fields[2] AS pos1, r.fields[3] AS id,
               r.fields[7] AS site_filter, r.fields[8] AS info,
               r.fields[9] AS format_keys, r.fields[10] AS sample_fields
        FROM hifi_lab_records r CROSS JOIN pair_identity p
        WHERE r.track='structural_variants'
    """)
```

`contig, start0, end0` identify the zero-based, half-open query window. Use
`fields` for the provider's original tab-separated columns in header order.
Overlapping records can appear once per window. Inspect the filters, REF and
ALT, genotype indices and phase sets. A phased file can contain unphased
records. Compare haplotypes only within the same phase set.

`hifi_lab_sources` gives one row per window for `small_variants`,
`structural_variants`, `repeats` and three CpG pileups. The `methylation`,
`methylation_hap1` and `methylation_hap2` tracks require type `Total`, `hap1`
and `hap2` respectively on every returned row.
Check its header and the source, index, lab plan, gVCF and manifest digests.
A track can be `recorded`, `no_overlap`, `not_supplied` or `contig_not_indexed`.
Only the first two have a count. An empty window cannot establish absence.
Read CpG score, type and coverage together with `fields[4:6]`. The pileup
lacks phase-set IDs. Haplotype numbers alone cannot establish parental origin
or connect different phase blocks. Missing methylation stays unknown.

The reader matches the installed lab plan to the active HiFi sample and gVCF
digest. Provider outputs remain unsigned. This comparison cannot authenticate
the underlying alignment or replace the engine's caller results. Raw windows
are unavailable after a HiFi withdrawal or correction. The reader reopens
after a lab sync and discards a query that overlaps the change. Keep windows
small and allow temporary space for the HiFi answer database and one indexed
track at a time.

### Compare repeat records

For a paired session with regional windows and a short-read repeat catalog,
`pair_repeats` keeps one row per short-read component. Select windows in
a first paired session with `SELECT DISTINCT contig, start0, end0 FROM
sr.main.caller_repeats WHERE contig IS NOT NULL`. Reopen with the desired
tuples as `hifi_windows`. Then query

```sql
SELECT locus_id, component, motif, repeat_estimate, status, reason,
       match_status, trgt_filter, trgt_format_status, trgt_gt, trgt_mc, trgt_ms
FROM pair_repeats ORDER BY locus_id, component
```

An exact match requires one TRGT record with the same ID, span and ordered
motifs. It establishes a shared locus definition only. Check FILTER (`.` is
unassessed), GT and the native fields. MC can include interrupted motifs.
MS gives motif spans within alleles. GT order can differ from the order of
AL, MC and MS. Do not assign phase by position. Keep all original refusals.

`pair_repeats` omits AM. For raw repeat records, read `trgt_version` and
`trgt_am_limit` alongside `fields` in `hifi_lab_records`. The reader preserves
the original sample column. A limit applies to the FORMAT/AM field even when
the sample value is missing. No limit authorizes a methylation interpretation.

| `trgt_am_limit` | Meaning |
|---|---|
| `reverse_strand_clipping` | TRGT 5.0.0 or 5.1.0, including builds `5.0.0-e9acee0` and `5.1.0-ec66463`. Clipping reverse reads can misorder CpG values and change AM even when GT agrees. |
| `evaluation_only` | The [6.0.0-rc1 release](https://github.com/PacificBiosciences/trgt/releases/tag/v6.0.0-rc1), including build `6.0.0-rc1-9b5406d`, reports a fix. It is a prerelease for evaluation. |
| `unverified_version` | A missing, ambiguous or unrecognized `##trgtVersion`. Check the original header in `hifi_lab_sources`. |
| `NULL` | No FORMAT/AM key on this repeat record, or a different track. |

The release note also mentions the BAM MC tag. In the VCF, MC counts motifs.
The separate CpG pileup tracks are outside this warning.

### HiFi provider tables

Use `hifi_tables=True` on a paired reader or a single HiFi catalog reader.
These whole files are independent of `hifi_windows`. Every opted-in lab
projection shares the same 100,000-record and 64 MiB capture limits. A
limit violation refuses the open. The same withdrawal and file checks apply.

```python
with PairedReader(root, sr="shortread", hifi="hifi", hifi_tables=True) as pair:
    files = pair.query("SELECT track, status, row_count, header FROM hifi_table_sources")
    rows = pair.query("""
        SELECT source, source_sha256, record_ordinal, fields[4] AS trid, fields[10] AS dropout
        FROM hifi_table_records WHERE track='trgt_dropouts' ORDER BY record_ordinal LIMIT 10
    """)
```

`hifi_table_sources` distinguishes `not_supplied` (null count), `empty` (zero)
and `recorded`. A header includes any comment lines followed by column labels.
`hifi_table_records` preserves every data row in the original tab-separated
field order, including blank fields. The source digest covers the installed
file. The one-based `record_ordinal` counts data rows within that file.
Order by it explicitly. All rows remain unsigned provider observations.

| Track | Reading the raw fields |
|---|---|
| `hiphase_blocks` | Keep sample, contig and phase block ID together. Start and end are one-based and inclusive, including single-position blocks. |
| `hiphase_stats` | Phasing counts and block statistics use the provider's chromosome labels. |
| `methbat_profile` | Read the version and header before comparing region labels and counts. A summary can coexist with `InsufficientData` in the comparison column. |
| `trgt_dropouts` | Keep the repeat definition, expected ploidy, counts and dropout label together. A blank label leaves the status open. |
| `bcftools_roh` | Preserve the original BED spans and quality scores. |
| `copy_number` | Headerless bedGraph has contig, start, end and estimated copy number. |
| `mitorsaw` | Use the VCF header, filters, FORMAT and sample fields together. |
| `mosdepth` | Depth summaries include overlapping groups. Check the chromosome label before aggregating. |

### HiFi provider gene records

Use `hifi_genes=True` on a paired reader or a single HiFi catalog reader. It
works with or without windows. The same verification, snapshot and withdrawal
checks apply. The default reader opens no extra lab files.

```python
with PairedReader(root, sr="shortread", hifi="hifi", hifi_genes=True) as pair:
    files = pair.query("SELECT track, status, row_count, metadata FROM hifi_gene_sources")
    records = pair.query("""
        SELECT track, gene, report_source, source, source_sha256, json_pointer, payload
        FROM hifi_gene_records WHERE lower(gene) = lower(?)
        ORDER BY track, json_pointer
    """, ["CYP2D6"])
```

`hifi_gene_sources` has one row per expected file. A `not_supplied` file has
no count. An `empty` file supplied the expected collection with zero entries.
A `recorded` file can include no-calls. Check the file-level metadata for
versions, matcher options and `vcfWarnings`. These warnings can include
reference substitutions and duplicate positions.

`hifi_gene_records` preserves each provider occurrence as JSON, keyed by its
source digest and JSON Pointer. A gene is the provider's original key and may
denote a region containing several genes. Search spelling and aliases carefully.
A missing key leaves the question open.

| Track | What each payload represents |
|---|---|
| `pbstarphase` | One `gene_details` entry including any alternative diplotypes and mapping evidence |
| `paraphase` | One locus, including any copy counts and read support |
| `pharmcat_match` | One indexed match result with its warnings and missing calls |
| `pharmcat_phenotype` | One gene and guideline source. Keep `report_source`, `callSource` and messages together |

The plan links these **unsigned provider observations** to the installed HiFi
sample and gVCF. It cannot authenticate how a specialist generated each result,
resolve differences between software or database versions, or prove agreement
with signed calls. A listed drug does not establish use or a treatment recommendation.

## What activates

A results download requires the v5 root export manifest, v5 completion marker, current assay currency and `v6/manifest.json` with schema `genome-engine/v6-delivery/1`. The authenticated publication binds the verification key and the exact manifest. The client checks the original compiler signature, inventory, applied ledger, contributing assays and local withdrawal history. Independent scientific review happens before release. An install signature alone provides no estimate of accuracy.

The client installs the signed database byte for byte. The original release files live under `results/<assay>/<install_id>/`. The local receipt uses `genome-engine/v6-install/1`. One schema-8 selector publishes all active assays together. Never choose a directory by its name or modification time.

Use a new release for results. Earlier result formats, selectors and configurations cannot activate. Keep any existing withdrawal records intact. The internal directory `.genome-state` owns the journal and locks. A folder of an older client is refused. Keep it with its history. Ask the operator for a fresh setup in an empty folder if you have an older configuration. The publisher must carry forward withdrawal history and minimum generations even on a first download.

## Withdrawal and recovery

A results sync records currency and withdrawal notices before downloading and checks them again before activation. A failed transfer leaves the prior selection in place, with every lab file that the update would have replaced. A new denial can still invalidate it immediately. The client removes the current report when the withdrawal journal changes. It also does so as soon as a listing shows an update that is not installed, and `START_HERE.md` then says only that an update is waiting. It reissues the report only after verifying the selected results. A replacement must apply current withdrawals before signing. Retirement and cleanup preserve the highest accepted withdrawal epoch for the sample across all assays.

Local commands require no credentials.

```bash
genome-sync local verify /absolute/path/to/donor shortread
genome-sync local recover /absolute/path/to/donor
genome-sync local rebind /absolute/path/to/donor
genome-sync local collect /absolute/path/to/donor --prune
```

Verification compares the current report with the active releases and their digests. It covers the results. `genome-sync sync --only lab` checks the lab files and restores missing ones. Local verification works offline and prints the date of the last results check, so run `genome-sync sync --only results` first to learn of a new withdrawal. Check that Destination names the store you are reading. Reopen its `results/donor_report.txt` only after “Sync complete.” Declining an update also returns exit code zero. From then on the store has no current report, and local verification and every query stop until the update is installed. Without a connection you may still use this copy if local verification passes. Give the date of the last check and say that newer corrections may exist. Do not use it after a withdrawal notice, or while an update that genome-sync has already seen is not installed. Recovery rebuilds withdrawal records from the journal and can finish an interrupted append. Sync results again to rebuild a missing current report. Preserve the files for reconciliation if a chain link, digest or projection disagrees. After moving a store, use rebind to verify it at the new path. Rebind cannot restore a revoked plan. The destination command only changes the saved path.

Collection protects active and leased generations and two preceding distinct committed manifests. Files removed from the publication are normally retained under `_retained/`. A later release can reuse verified files. Use `--prune` only to opt into deletion of retained copies.

## Development

```bash
uv run pytest
uv build
```

The integration suite uses a local B2 double and synthetic signed databases. It exercises fresh downloads, existing lab files, interrupted transfers, corruption, multi-assay activation, withdrawal during SQL, recovery and collection.
