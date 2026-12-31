# genome-sync

Fail-closed synchronization client and stateless read-only SQL wrapper for `delivery-wire-v1` genome deliveries.

## Install & First Run

```bash
uv tool install git+https://github.com/markusstrasser/genome-sync@released
genome-sync
```

This works on macOS, Linux and Windows. Native Windows needs [uv](https://docs.astral.sh/uv/) and Git. There the command does not update itself while it runs. It prints the update command instead.

Paste your time-limited activation code (`GS1....END`) into the hidden prompt, choose a folder and confirm the download. Run `genome-sync` again to resume or update.

Your access is a B2 key that can only read your own delivery. It is saved with the folder in `~/.config/genome-sync/config.json` (or under `XDG_CONFIG_HOME`), readable only by your account (mode `0600`). The key is stored as plain text, so keep that file out of shared or published dotfiles and backups. A symlinked `~/.config` or `config.json` works. Windows has no `0600` mode. There the file is as private as your user profile folder.

## Commands

- `genome-sync` / `genome-sync sync` / `genome-sync pull [--only results|lab|all] [--exclude results|lab] [--prune] [--jobs 1..16] [--yes] [--dry-run]` — download, verify and activate the current signed delivery from Backblaze B2. Finished files survive an interruption, so the next run downloads only the rest. Staged results of a replaced or withdrawn release are deleted.
- `genome-sync activate [--dest FOLDER] [--code-stdin]` — redeem an invitation and save its access. A renewal keeps your folder and selection.
- `genome-sync status` — show the saved setup and the local release.
- `genome-sync destination <folder>` — use another existing folder. Moves no files.
- `genome-sync query <folder> [--allow-dir DIR] [--max-age-hours HOURS] [--strict-open]` — run one read-only `SELECT` from stdin against the active `genome.duckdb` with pinned DuckDB optimizer guards, private spill storage (`2 GB`), and one currency and withdrawal check, repeated after the SQL if the local control changed (`--strict-open` adds full file SHA-256 + signed-table/view EXPLAIN verification):
  - Exit `0`: verified JSON `{"freshness": {...}, "rows": [...]}`.
  - Exit `2`: SQL syntax/binder/catalog/permission error with DuckDB's own hints (`Folder verification is intact; fix your SQL and retry.`).
  - Exit `3`: cryptographic, anti-rollback, integrity, or withdrawal hold (`QUERY WITHHELD`).
- `genome-sync local {verify,gc,status} <folder> [--prune]` — offline verification, generation/attic reclamation, and local state inspection. `gc` and `sync` exit `1` and name the files if a withdrawn or replaced file cannot be deleted. The withdrawal is already recorded then, and the next run tries again. `gc` also deletes the staged results and partial downloads of an interrupted sync, so it refuses to run during a sync. On Windows, close any program that has `genome.duckdb` open.
- `genome-sync doctor` — offline check of the configuration, folder, DuckDB and B2 library.
- `genome-sync invite --pubkeys @operator-keys.json [--hours 24|72|120]` — operator command to issue a time-limited encrypted invitation carrying the unified operator publisher keys (`{key_id: pubkey_hex}`, supporting monotonic key rotation). Release packages built with `scripts/build_package.py --pubkeys` embed `operator-keys.json` (`PINNED_OPERATOR_KEYS`) and fail closed during `genome-sync activate` if an invitation carries keys outside the pinned map, so one packaged installer serves multiple distinct recipients under a single operator publisher identity.

For a one-off or recovery run, set `B2_APPLICATION_KEY_ID` and `B2_APPLICATION_KEY`. Alone they replace the saved access for that run. With `genome-sync sync --dest <folder> <delivery-id>` no saved setup is needed. Neither form saves anything.

## Local Folder Layout

```text
<donor-folder>/
  START_HERE.md                  # Prescriptive guide (<2 KB; WITHDRAWN > WAITING > ACTIVE)
  donor_report.txt               # Verified report (unlinked before committing WAITING/WITHDRAWN or another release; restored from generations/ if missing)
  EVIDENCE.md                    # Schema & evidence-tier reference of the active release
  survey.md                      # Your own answers, if the release has them (removed with a withdrawn release)
  generations/g<N>-<sha12>/      # Immutable (0555/0444) active generation (genome.duckdb, manifest.json, report_items.json)
  labs/<assay_id>/               # Verified original lab reads (CRAM/BAM + index)
  _retained/                     # Removed/damaged original lab files kept until explicit --prune
  .genome-sync/                  # Verbatim CURRENT.json, state.json, staged lab downloads, sync.lock, control.lock
```

An external anti-rollback floor is maintained outside the synced folder at `~/.local/state/genome-sync/floors/<sha256(donor_id)>.json` (respecting `XDG_STATE_HOME`) to detect folder rollbacks and Time Machine restores.

## Optional Unsealed Read Verification (`genome-engine`)

Original files in `labs/<assay>/` (aligned, indexed CRAM/BAM or unaligned HiFi movie BAMs) are unsigned. When `genome-engine` is available locally, read-level spot checks on operator-released, manifest-pinned **aligned, indexed** BAM/CRAM files use:

- `python -m engine.reads.donor_cli --donor-dir <donor-folder> --fasta <GRCh38.fa> --kind allele|reference|phase|mosaic|sentinel --allele <chr:pos:ref:alt> [--partner <chr:pos:ref:alt>] [--ploidy <n>] [--assay <assay_id>] [--reference-digest <sha256>] [--verify-full-sha256]` — by default `engine.reads.fast_custody` verifies regular-file custody, manifest byte sizes, BGZF EOF/CRAM headers, and the `.fai` digest (`alignment_digest_verified=false`); add `--verify-full-sha256` to check full BAM/CRAM and index SHA-256 against the manifest. `--reference-digest` defaults to Broad GRCh38; for aligned HiFi BAMs using the pinned HiFi `grch38_no_alt.fa`, pass `--reference-digest d2b7be348fb20af46461855faec64dfbd21532620bd125783df050180446055e`. `--partner` is required for `--kind phase`; `--ploidy` is required on chrX/chrY/chrM; `--kind sentinel` runs `engine.reads.kmer_sentinel` across unmapped, low-MAPQ, and false-duplication reads of an aligned, indexed BAM/CRAM. `donor_cli` cannot check unaligned HiFi movie BAMs or locally aligned copies in a synced folder (replacing a file or adding an unregistered file under `labs/` fails custody); the operator must release an aligned, indexed file. `--assay <id>` filters single-file assays; folders whose manifest pins multiple `.bam`/`.cram` files under one assay (such as multi-movie HiFi deliveries) are not currently supported by `donor_cli --donor-dir .`. Every output stamps `unsealed_observation=True` and `cannot_override_signed_claim=True`.
- `python -m engine.ingest.late_fusion` — operator-side paired HiFi+SR DeepVariant PL late-fusion VCF tool (separate from signed `genome.duckdb` deliveries).

## Wire Contract (`genome_sync.wire`)

`genome_sync.wire` is a zero-engine-dependency public module implementing `delivery-wire-v1`:

- Signed Ed25519 envelopes (`delivery-wire-v1/envelope`) with domain separation (`genome-sync/current/v1`, `genome-sync/manifest/v1`), pinned operator keys, and explicit rejection of small-order/non-canonical points and signatures.
- Monotonic `CURRENT.json` (`delivery-wire-v1/current`) with strict `control_seq` conflict detection, non-decreasing `minimum_generation`/`withdrawn_generations`, and permanent `(generation, manifest_sha256)` binding.
- Signed `manifest.json` (`delivery-wire-v1/manifest`) binding `genome.duckdb`, `report_items.json` (`report-items/v2` or `report-items/v3`), `donor_report.txt`, optional `changes.json` (`donor-changes/v1`), `labs[]`, `manifest_signed_tables`, and `manifest_signed_views` (flat `main` schema, exact normalized DDL, canonical `WITH _guard AS MATERIALIZED` optimizer guard, and structural `EXPLAIN (FORMAT JSON)` verification).

## Development

```bash
uv sync --locked
uvx ruff check src/ tests/
uv run --no-sync pytest
```
