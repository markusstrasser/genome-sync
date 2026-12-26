"""Positive-control regression tests for wave-3 security, custody, spill, and guide hardening."""

from __future__ import annotations

import errno
import io
import os
import signal
import stat
import subprocess
import sys
from pathlib import Path

import duckdb
import pytest
import test_native_activation as _native
import test_paired_reader as _pairing
from conftest import _write_lab_snapshot
from test_combined_report import ANSWERS, combine, other_table
from test_hifi_lab import LR, PREFIX, WINDOWS, _payloads, _sync_lab
from test_native_activation import (
    ASSAY,
    EMPTY,
    SAMPLE,
    make_delivery,
    package,
    plan,
    recalls,
    remote,
    sync,
)
from test_reader_evidence import report
from test_sync_integration import (
    _manifest,
    _plain,
    _run,
    _write_results_withdrawal,
)

from genome_sync import cli, hifi_lab, pair_identity, updates
from genome_sync import reader as reader_mod
from genome_sync.activation import (
    _catalog_tables,
    _evidence_guide,
    _table_columns,
    collect,
    guides,
    open_store,
)
from genome_sync.journal import QUERIES, WITHDRAWN
from genome_sync.reader import CATALOG, PairedReader, Reader, verify
from genome_sync.storage import (
    BASE,
    GUIDE,
    Refused,
    decode,
    encode,
    load,
    sha,
)

active = _native.active
delivery_bytes = _native.delivery_bytes
first_store = _native.first_store


def test_duckdb_spill_stays_out_of_cwd_and_cleans_up(active, tmp_path, monkeypatch):
    """Opus #3: DuckDB sessions must spill to a private 0700 temp_directory, never ./.tmp."""
    client = active
    work_cwd = tmp_path / "caller_cwd"
    work_cwd.mkdir()
    monkeypatch.chdir(work_cwd)
    monkeypatch.setitem(reader_mod._CONFIG, "memory_limit", "64MB")
    monkeypatch.setitem(reader_mod._CONFIG, "threads", "1")

    # Test both single-DB Reader and in-memory combined/attached sessions.
    publish_dir = tmp_path / "pair"
    publish_dir.mkdir()
    _pairing.publish(client, publish_dir / "sr", ASSAY, 2)
    _pairing.publish(client, publish_dir / "lr", LR)
    combine(client, publish_dir)
    sync(client)
    monkeypatch.setattr(
        pair_identity,
        "verify_pair",
        lambda db, _manifests: db.execute("CREATE TEMP TABLE pair_identity AS SELECT true AS checked, 'same_donor' AS verdict"),
    )

    for opener in (
        lambda: Reader(client.destination, ASSAY),
        lambda: Reader(client.destination, "combined"),
        lambda: PairedReader(client.destination, sr=ASSAY, hifi=LR),
    ):
        with opener() as r:
            rows = r.query(
                "SELECT current_setting('temp_directory') AS temp_dir, "
                "current_setting('max_temp_directory_size') AS max_size"
            )
            temp_dir = Path(rows[0]["temp_dir"])
            assert temp_dir.name == "spill" and temp_dir != work_cwd / ".tmp"
            assert temp_dir.is_dir() and stat.S_IMODE(temp_dir.stat().st_mode) == 0o700
            assert "GiB" in rows[0]["max_size"] and float(rows[0]["max_size"].split()[0]) <= 2.1
            spilled = r.query(
                "SELECT count(*) AS n FROM ("
                "SELECT i, repeat('x', 400) AS s FROM range(300000) t(i) ORDER BY i % 100000, s"
                ")"
            )
            assert spilled == [{"n": 300000}]
            assert list(work_cwd.iterdir()) == []
        assert not temp_dir.exists()

    # Also verify _connect_readonly (used by activation._catalog_tables / assets._has_question).
    db_file = tmp_path / "ro.duckdb"
    with duckdb.connect(str(db_file)) as db:
        db.execute("CREATE TABLE t AS SELECT 1 AS x")
    with reader_mod._connect_readonly(db_file) as db:
        temp_dir_str, max_size, ext, locked = db.execute(
            "SELECT current_setting('temp_directory'), "
            "current_setting('max_temp_directory_size'), "
            "current_setting('enable_external_access'), "
            "current_setting('lock_configuration')"
        ).fetchone()  # type: ignore[misc]
        ro_spill = Path(temp_dir_str)
        assert ro_spill.name == "spill" and stat.S_IMODE(ro_spill.stat().st_mode) == 0o700
        assert "GiB" in max_size and float(max_size.split()[0]) <= 2.1
        assert ext is False and locked is True
    assert not ro_spill.exists()
    assert list(work_cwd.iterdir()) == []


@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGHUP])
def test_lab_replacement_rolls_back_on_sigterm_and_sighup(fake_genome_sync, sig):
    """Opus #1 / Astra S1-03: SIGTERM/SIGHUP must unwind replacing() and restore old lab files."""
    client = fake_genome_sync
    res = _run(client, "setup", "--dest", str(client.destination), "--only", "lab", "--yes", client.donor)
    assert res.returncode == 0, res.stdout + res.stderr
    root = client.destination
    names = sorted(client.payloads)[:2]
    work = root / ".genome-download-tmp.sigtest"
    work.mkdir()
    for name in names:
        (work / Path(name).name).write_bytes(b"replacement-bytes")
    (work / "replacements.tsv").write_text("".join(f"{name}\t{work / Path(name).name}\n" for name in names))

    helper = (
        "import sys, time\n"
        "from pathlib import Path\n"
        "from genome_sync.storage import SELECTOR, load\n"
        "from genome_sync.transaction import replacing\n"
        "root, work = Path(sys.argv[1]), Path(sys.argv[2])\n"
        "prior = load(root / SELECTOR)\n"
        "with replacing(root, work, prior):\n"
        "    print('READY', flush=True)\n"
        "    time.sleep(30)\n"
    )
    proc = subprocess.Popen(
        [sys.executable, "-c", helper, str(root), str(work)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert proc.stdout is not None and proc.stdout.readline().strip() == "READY"
        assert all((root / name).read_bytes() == b"replacement-bytes" for name in names)
        os.kill(proc.pid, sig)
        rc = proc.wait(timeout=15)
        assert rc == 128 + int(sig)
    finally:
        if proc.poll() is None:
            proc.kill()
    # Even if shell cleanup removes work, the live lab files have been restored.
    assert all((root / name).read_bytes() == client.payloads[name] for name in names)


def test_lab_rollback_continues_past_failed_file_and_syncs_backup_dir(fake_genome_sync, monkeypatch):
    """Opus #1 / Astra S1-03: rollback must continue past one failed restore and sync backup dir before swap."""
    from genome_sync import transaction

    client = fake_genome_sync
    res = _run(client, "setup", "--dest", str(client.destination), "--only", "lab", "--yes", client.donor)
    assert res.returncode == 0, res.stdout + res.stderr
    root, prior = client.destination, _manifest(client)
    names = sorted(client.payloads)[:3]
    work = root / ".genome-download-tmp.resilient"
    work.mkdir()
    for name in names:
        (work / Path(name).name).write_bytes(b"new-bytes")
    (work / "replacements.tsv").write_text("".join(f"{name}\t{work / Path(name).name}\n" for name in names))

    events: list[str] = []
    real_replace = os.replace
    real_sync = transaction.sync
    fail_target = Path(names[1]).name
    rolling_back = False

    def traced_sync(fd):
        events.append("sync")
        return real_sync(fd)

    def traced_replace(src, dst, *, src_dir_fd=None, dst_dir_fd=None):
        if rolling_back and dst == fail_target:
            raise OSError(errno.EACCES, "injected restore failure")
        events.append(f"replace:{src}->{dst}")
        return real_replace(src, dst, src_dir_fd=src_dir_fd, dst_dir_fd=dst_dir_fd)

    monkeypatch.setattr(transaction, "sync", traced_sync)
    monkeypatch.setattr(os, "replace", traced_replace)

    with pytest.raises(Refused, match="abort"), transaction.replacing(root, work, prior):
        # Verify backup_fd was synced between moving target->old and moving temporary->target.
        first_old = f"replace:{Path(names[0]).name}->{Path(names[0]).name}.old"
        first_new = f"replace:{Path(names[0]).name}->{Path(names[0]).name}"
        idx_old = events.index(first_old)
        idx_new = events.index(first_new, idx_old + 1)
        assert "sync" in events[idx_old + 1 : idx_new]
        rolling_back = True
        raise Refused("abort")

    # File 0 and file 2 were restored even though file 1's rollback failed.
    assert (root / names[0]).read_bytes() == client.payloads[names[0]]
    assert (root / names[2]).read_bytes() == client.payloads[names[2]]


def test_first_sync_recovers_orphaned_atomic_temp_and_rejects_foreign(fake_genome_sync, delivery_bytes):
    """Opus #4 / Astra S1-08: orphaned .genome-temp-<32hex> in root must not brick first sync."""
    client, root = fake_genome_sync, fake_genome_sync.destination
    root.mkdir(parents=True, exist_ok=True)
    package(client, delivery_bytes, 1)

    orphan = root / (".genome-temp-" + "a" * 32)
    orphan.write_bytes(b"interrupted atomic write")
    # Dry-run accepts the regular atomic temp without deleting it.
    sync(client, "--dry-run")
    assert orphan.exists()

    # Non-32-hex temp file is still rejected as foreign.
    foreign_temp = root / ".genome-temp-notes"
    foreign_temp.write_bytes(b"user file")
    sync(client, fail="was in this folder before genome-sync")
    assert foreign_temp.read_bytes() == b"user file"
    foreign_temp.unlink()

    # Directory with 32-hex temp name is still rejected.
    bad_dir = root / (".genome-temp-" + "b" * 32)
    bad_dir.mkdir()
    sync(client, fail="unsafe file")
    bad_dir.rmdir()

    # Real sync recovers and cleans up the orphaned atomic temp.
    sync(client)
    assert not orphan.exists()
    assert verify(root, ASSAY)["generation"] == 1


def test_stale_download_tmp_dirs_swept_on_next_sync(active):
    """Opus #5: stale client-owned .genome-download-tmp.* dirs are swept once writer lock FD 7 is held."""
    client, root = active, active.destination
    stale1 = root / ".genome-download-tmp.dead01"
    stale2 = root / ".genome-download-tmp.dead02"
    (stale1 / "nested").mkdir(parents=True)
    (stale1 / ".genome-sync-temp").write_bytes(b"genome-sync-temp/v1\n")
    ro_file = stale1 / "nested" / "payload.bin"
    ro_file.write_bytes(b"leaked payload")
    ro_file.chmod(0o400)
    stale2.mkdir()
    (stale2 / ".genome-sync-temp").write_bytes(b"genome-sync-temp/v1\n")
    (stale2 / "part").write_bytes(b"leaked 2")

    # Dry-run does not sweep.
    sync(client, "--dry-run")
    assert stale1.exists() and stale2.exists()

    # Real sync sweeps both stale owned dirs under FD 7.
    sync(client)
    assert not stale1.exists() and not stale2.exists()

    # Symlink named .genome-download-tmp.* is never followed or unlinked (even with marker in target); tree check refuses it.
    outside = root.parent / "keep_outside"
    outside.mkdir()
    (outside / ".genome-sync-temp").write_bytes(b"genome-sync-temp/v1\n")
    sentinel = outside / "precious.txt"
    sentinel.write_bytes(b"keep")
    (root / ".genome-download-tmp.evil12").symlink_to(outside)
    sync(client, fail="symlink found inside destination")
    assert sentinel.read_bytes() == b"keep"


def test_gc_refuses_to_delete_unowned_32hex_directory(active, delivery_bytes):
    """Astra S1-04 / Opus F5: GC never deletes unowned 32-hex dirs; collect refuses, post-publish sync warns."""
    client, root = active, active.destination
    foreign_dir = root / "results" / ASSAY / "0123456789abcdef0123456789abcdef" / "independent-analysis"
    foreign_dir.mkdir(parents=True)
    sentinel = foreign_dir / "irreplaceable.txt"
    sentinel.write_bytes(b"donor notes")

    with pytest.raises(Refused, match="unowned"):
        collect(root)
    assert sentinel.read_bytes() == b"donor notes"

    package(client, delivery_bytes, 2)
    res = _run(client, "--dest", str(root), "--only", "results", "--yes", client.donor)
    assert res.returncode == 0, res.stdout + res.stderr
    assert "Sync complete." in res.stdout
    assert "unowned" in res.stderr
    assert sentinel.read_bytes() == b"donor notes"

    # Once moved away, collect succeeds cleanly.
    sentinel.unlink()
    foreign_dir.rmdir()
    foreign_dir.parent.rmdir()
    assert not collect(root)
    assert verify(root, ASSAY)["generation"] == 2


def test_rejected_manifest_does_not_poison_generation_floor(active, delivery_bytes, tmp_path):
    """Astra S1-05: a manifest failing assay binding or inventory must not poison the generation floor."""
    client, root = active, active.destination

    # Case 1: Wrong-assay signed gen-80 manifest packaged under ASSAY.
    other_fixture = make_delivery(tmp_path / "other", assay="other")
    objects, body = _native.signed(
        other_fixture[0],
        {
            **other_fixture[1],
            "donor_id": client.donor,
            "generation": 80,
            "assay_bindings": {
                "SR": {
                    "assay_id": "other",
                    "plan_sha256": plan(80),
                    "calls_sha256": sha(b"calls"),
                }
            },
        },
    )
    payload = {**objects, "v6/manifest.json": encode(body), "stage_a/result.tsv": b"80"}
    entries = [_plain(k, v) for k, v in payload.items()]
    from test_sync_integration import _write_results_snapshot

    _write_results_snapshot(client, entries, assay=ASSAY, published_at="2026-01-02T00:00:00Z")
    marker = remote(client) / "_COMPLETE.json"
    marker.write_bytes(
        encode({**load(marker), "schema_version": "donor-results-completion/v5", "plan_sha256": plan(80)})
    )
    (remote(client) / "_currency.json").write_bytes(
        encode({
            "donor_id": client.donor,
            "assay_id": ASSAY,
            "sample_id": SAMPLE,
            "minimum_generation": 0,
            "withdrawals": EMPTY,
            "notices": {},
        })
    )
    sync(client, fail="assay binding differs from completion")

    # Publisher corrects ASSAY with legitimate generation 2 (newer timestamp): must NOT be bricked by gen 80.
    package(client, delivery_bytes, 2, day=3)
    sync(client)
    assert verify(root, ASSAY)["generation"] == 2

    # Case 2: Corrupted-inventory gen-80 manifest fails inner inventory and must not poison floor to 80.
    package(client, delivery_bytes, 80, day=5, corrupt=True)
    sync(client, fail="inner inventory")
    # Older timestamp than unseen (day 4 < day 5) is still blocked.
    package(client, delivery_bytes, 3, day=4)
    sync(client, fail="unverified newer release")
    # Newer corrected legitimate generation 3 (day 6 > day 5) succeeds.
    package(client, delivery_bytes, 3, day=6)
    sync(client)
    assert verify(root, ASSAY)["generation"] == 3


@pytest.mark.parametrize("defect", ["extra_field", "bad_notices", "bad_notice_item", "bad_minimum"])
def test_invalid_currency_bulletin_persists_only_negative_evidence_not_corrections(active, delivery_bytes, defect):
    """Astra S1-06: invalid currency bulletins may salvage denials, never persist corrections or upgrades."""
    client, root = active, active.destination
    target_claim = delivery_bytes[2]
    claims = {
        "as_of": "2026-01-05T00:00:00.000000Z",
        "entries": {target_claim: "recalled"},
        "corrections": {"site_call.copies/GENE@next": {target_claim: "reviewed"}},
    }
    currency: dict[str, object] = {"withdrawals": claims}
    if defect == "extra_field":
        currency["unexpected_field"] = 1
    elif defect == "bad_notices":
        currency["notices"] = "not-a-dict"
    elif defect == "bad_notice_item":
        currency["notices"] = {"badkey": {"donor_id": client.donor, "assay_id": ASSAY, "plan_sha256": plan(9)}}
    elif defect == "bad_minimum":
        currency["minimum_generation"] = "invalid"

    package(client, delivery_bytes, 2, currency=currency)
    sync(client, fail="withdrawal control")

    saved = load(root / BASE / ASSAY / "withdrawals.json")
    assert saved["entries"] == {target_claim: "recalled"}
    assert saved["corrections"] == {}
    assert saved["as_of"] != claims["as_of"]


def test_cli_query_rejects_empty_hifi_and_empty_assay(active):
    """Astra S1-10: empty --hifi must fail with a parser error, never fall back to single-assay Reader."""
    client, root = active, active.destination
    for args, expected in (
        ([ASSAY, "--hifi", ""], "--hifi requires a nonempty assay ID"),
        ([ASSAY, "--hifi", "   "], "--hifi requires a nonempty assay ID"),
        (["combined", "--hifi", ""], "combined takes neither --catalog nor --hifi"),
        ([""], "assay requires a nonempty assay ID"),
    ):
        run = subprocess.run(
            [client.command, "query", str(root), *args],
            check=False,
            env=client.environment,
            input="SELECT 1",
            text=True,
            capture_output=True,
        )
        assert run.returncode == 2, (args, run.stdout, run.stderr)
        assert not run.stdout
        assert expected in run.stderr


def test_cli_query_cursor_write_failure_emits_nothing_before_withheld(active, delivery_bytes, monkeypatch, capsys):
    """Astra S1-09: failed cursor persistence must withhold stdout rather than emit then print withheld."""
    client, root = active, active.destination
    package(client, delivery_bytes, 2)
    sync(client)

    real_staged_put = updates.staged_put

    def fail_queries(path, data, mode=0o600):
        if path.name == QUERIES:
            raise OSError(errno.ENOSPC, "No space left on device")
        return real_staged_put(path, data, mode)

    monkeypatch.setattr(updates, "staged_put", fail_queries)
    monkeypatch.setattr(sys, "stdin", io.StringIO("SELECT 1 AS secret_val"))
    with pytest.raises(SystemExit) as exc:
        cli._query([str(root), ASSAY])
    assert exc.value.code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "secret_val" not in captured.out
    assert "query withheld" in captured.err

    # Also test real OS permission failure (read-only .genome-state) with zero mocks.
    monkeypatch.undo()
    state_dir = root / BASE
    state_dir.chmod(0o500)
    try:
        run = subprocess.run(
            [client.command, "query", str(root), ASSAY],
            env=client.environment,
            input="SELECT 1 AS secret_val",
            text=True,
            capture_output=True,
            check=False,
        )
    finally:
        state_dir.chmod(0o700)
    assert run.returncode == 1
    assert run.stdout == ""
    assert "secret_val" not in run.stdout
    assert "query withheld" in run.stderr


def test_catalog_helpers_raise_on_corrupt_db_and_guide_warns(active, delivery_bytes, tmp_path):
    """Astra S2-10 / Opus #11: corrupt DuckDB must raise in helpers and warn in START_HERE.md."""
    corrupt = tmp_path / "corrupt.duckdb"
    corrupt.write_bytes(b"not a valid duckdb file")
    with pytest.raises(duckdb.Error):
        _catalog_tables(corrupt)
    with pytest.raises(duckdb.Error):
        _table_columns(corrupt, "sv_comparison")
    assert _catalog_tables(tmp_path / "missing.duckdb") == set()

    # Corrupt donor.duckdb on an active store -> guides() warns instead of silently omitting SV caveats.
    client, root = active, active.destination
    package(client, delivery_bytes, 2, extra=report(tmp_path))
    sync(client)
    descriptor = _manifest(client)
    base = descriptor["active_results"][ASSAY]["local_path"]
    cat_path = root / base / "donor.duckdb"
    cat_path.chmod(0o600)
    cat_path.write_bytes(b"not a valid duckdb file")
    store = open_store(root)
    chain = store.replay()
    guides(root, descriptor, state=chain[next(reversed(chain))])
    guide_text = (root / GUIDE).read_text()
    assert "could not inspect `donor.duckdb`" in guide_text
    assert "structural-variant caveats could not be verified" in guide_text

    # Corrupt combined/answers.duckdb -> guides() warns in combined section.
    pair_dir = tmp_path / "pair"
    pair_dir.mkdir()
    _pairing.publish(client, pair_dir / "sr", ASSAY, 3)
    _pairing.publish(client, pair_dir / "lr", LR, 1)
    combine(client, pair_dir, other_table(ANSWERS + "; CREATE TABLE sv_comparison (status VARCHAR, trap VARCHAR)"))
    sync(client)
    descriptor = _manifest(client)
    combined_db = root / descriptor["active_results"][LR]["local_path"] / "combined" / "answers.duckdb"
    combined_db.chmod(0o600)
    combined_db.write_bytes(b"corrupt combined")
    chain = open_store(root).replay()
    guides(root, descriptor, state=chain[next(reversed(chain))])
    assert "could not inspect `combined/answers.duckdb`" in (root / GUIDE).read_text()


def test_evidence_guide_rejects_tampered_file_bytes(tmp_path):
    """Astra S2-11: _evidence_guide must hash-verify EVIDENCE.md bytes, not merely open it."""
    root = tmp_path / "store"
    base = "results/shortread/" + "a" * 32
    (root / base).mkdir(parents=True)
    header = "identifier\ttitle\tlink\tjoin_kind\tjoin_key\tsupports\tlocal_file\tsha256\tcheck\twarning\tinput_sha256\n"
    payload = b"# guide\n"
    digest = sha(payload)
    valid = f"sources/documents/{digest}/EVIDENCE.md"
    target_file = root / valid
    target_file.parent.mkdir(parents=True)
    target_file.write_bytes(payload)
    raw = (
        header
        + f"docs/reader/EVIDENCE.md\tguide\t../../../{valid}\ttable\tx\tdoc\t{valid}\t{digest}\tdocument\t\t{digest}\n"
    ).encode()
    (root / base / "sources.tsv").write_bytes(raw)
    files = {
        f"{base}/sources.tsv": {"sha256": sha(raw), "size": len(raw)},
        valid: {"sha256": digest, "size": len(payload)},
    }
    assert _evidence_guide(root, files, base) == valid

    # Tamper bytes while preserving exact length.
    target_file.write_bytes(b"# EVIL!\n")
    assert _evidence_guide(root, files, base) is None


def test_lab_only_sync_preserves_withdrawal_guide_over_waiting_and_current(active):
    """Astra S2-12: blocked-guide precedence withdrawal > waiting > current survives lab-only sync."""
    client, root = active, active.destination
    notice = _write_results_withdrawal(client, plan_sha256=plan(1))
    sync(client, fail="results package withdrawn")
    assert (root / GUIDE).read_text().startswith(WITHDRAWN)
    assert notice["reason"] in (root / GUIDE).read_text()

    # Now leave an unsettled update AND run a lab-only sync (which calls guides(..., waiting=True)).
    _write_results_withdrawal(client, plan_sha256=plan(1), reason="newer notice")
    sync(
        client,
        fail="withdrawal control error",
        environment={**client.environment, "FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "_WITHDRAWN.json"},
    )
    lab_res = _run(client, "--dest", str(root), "--only", "lab", "--yes", client.donor)
    assert lab_res.returncode == 0, lab_res.stdout + lab_res.stderr
    page = (root / GUIDE).read_text()
    assert page.startswith(WITHDRAWN)
    assert notice["reason"] in page
    assert "# Update waiting" not in page


def test_hifi_guide_withholds_lab_and_reads_recommendations_on_withdrawal_or_invalid_plan(
    fake_genome_sync, tmp_path
):
    """Astra S1-12: START_HERE.md must align HiFi lab/reads guidance with hifi_lab withdrawal & validity policy."""
    client, root = fake_genome_sync, fake_genome_sync.destination
    # Publish a HiFi release that has an active withdrawal/correction entry on its sample.
    fixture = make_delivery(tmp_path / "lr", LR)
    ledger = recalls(fixture)
    objects, manifest, target_id = fixture
    folder = tmp_path / "lr"
    with duckdb.connect(str(folder / "answers.duckdb")) as db:
        db.execute(
            """
            CREATE OR REPLACE TABLE claims AS
            SELECT * EXCLUDE (claim_id, caveat), claim_id, NULL::VARCHAR AS reason,
                   '7' AS payload_json, false AS is_withdrawn FROM claims
            UNION ALL
            SELECT NULL, 'refused', NULL, ?, 'controls/identity_unverified', NULL, false
            """,
            ["controls.fingerprint/" + manifest["sample_id"]],
        )
        db.execute(
            """
            CREATE OR REPLACE TABLE claims AS
            SELECT *, 'test' AS rule_class, 1 AS rule_version,
                   []::VARCHAR[] AS inputs, []::VARCHAR[] AS refused_by,
                   'test' AS evidence_kind, 'source' AS evidence_key,
                   NULL::VARCHAR AS caveat FROM claims
            """
        )
        db.execute("COPY claims TO ? (FORMAT PARQUET)", [str(folder / "claims.parquet")])
    objects["v6/answers.duckdb"] = (folder / "answers.duckdb").read_bytes()
    objects["v6/shards/claims.parquet"] = (folder / "claims.parquet").read_bytes()
    manifest = {
        **manifest,
        "assays": ["HIFI"],
        "primary_assay": "HIFI",
        "assay_bindings": {
            "HIFI": {"assay_id": LR, "plan_sha256": plan(1), "calls_sha256": sha(b"other")}
        },
        "withdrawals": ledger,
    }
    cat_dir = tmp_path / "cat"
    cat_dir.mkdir()
    package(
        client,
        (objects, manifest, target_id),
        1,
        assay=LR,
        currency={"withdrawals": ledger},
        extra=report(cat_dir, withdrawals=ledger, mode="HIFI", calls=sha(b"other")),
    )
    lab_dir = tmp_path / "lab"
    lab_dir.mkdir()
    lab_files = {
        **_payloads(lab_dir),
        PREFIX + "reads.bam": b"bam-bytes",
        PREFIX + "reads.bam.bai": b"bai-bytes",
    }
    _write_lab_snapshot(Path(client.environment["FAKE_B2_ROOT"]), client.donor, lab_files, assay=LR)
    res = _run(client, "--dest", str(root), "--yes", client.donor)
    assert res.returncode == 0, res.stdout + res.stderr

    guide_text = (root / GUIDE).read_text()
    assert "## Inspect HiFi lab records" not in guide_text
    assert "## Inspect HiFi reads" not in guide_text
    assert "samtools view" not in guide_text
    assert "hifi_windows" not in guide_text
    assert "require withdrawal review" in guide_text
    with pytest.raises(Refused, match="withdrawal review"):
        Reader(root, LR, database=CATALOG, hifi_windows=WINDOWS)

    # Even with reads-only HiFi lab and no withdrawals, an invalid/incomplete lab plan must not recommend samtools.
    clean_dir = tmp_path / "clean"
    clean_dir.mkdir()
    clean_client = _pairing.make_fake_genome_sync(clean_dir)
    _pairing.publish(clean_client, clean_dir / "lr", LR)
    sync(clean_client)
    _sync_lab(clean_client, {PREFIX + "reads.bam": b"bam", PREFIX + "reads.bam.bai": b"bai"})
    clean_root = clean_client.destination
    descriptor = _manifest(clean_client)
    bad_descriptor = {**descriptor, "unavailable_files": {PREFIX + "reads.bam": descriptor["files"][PREFIX + "reads.bam"]}}
    lr_manifest = decode((clean_root / descriptor["active_results"][LR]["local_path"] / "v6/manifest.json").read_bytes())
    assessment = hifi_lab.assess_lab(clean_root, bad_descriptor, lr_manifest, EMPTY, has_catalog=True)
    assert assessment.status == "incomplete"
    chain = open_store(clean_root).replay()
    guides(clean_root, bad_descriptor, state=chain[next(reversed(chain))])
    bad_guide = (clean_root / GUIDE).read_text()
    assert "## Inspect HiFi reads" not in bad_guide
    assert "samtools view" not in bad_guide
    assert "incomplete or could not be verified" in bad_guide


def test_reader_constructor_does_not_redundantly_rehash_snapshot(active, delivery_bytes, tmp_path, monkeypatch):
    """Astra S2-01: constructor skips redundant full-DB rehash while preserving pre/post query checks."""
    client, root = active, active.destination
    package(client, delivery_bytes, 2, extra=report(tmp_path))
    sync(client)

    catalog_path = root / _manifest(client)["active_results"][ASSAY]["local_path"] / "donor.duckdb"
    integrity_calls: list[Path] = []
    check_calls: list[Path] = []
    copy_calls: list[Path] = []

    real_integrity = reader_mod.integrity
    real_check = reader_mod.check
    real_private_copy = reader_mod.private_copy

    def count_integrity(folder, record, donor, chain, *, spool=None):
        integrity_calls.append(folder)
        return real_integrity(folder, record, donor, chain, spool=spool)

    def count_check(path, expected, size=None):
        check_calls.append(path)
        return real_check(path, expected, size)

    def count_copy(source, target, expected):
        copy_calls.append(source)
        return real_private_copy(source, target, expected)

    monkeypatch.setattr(reader_mod, "integrity", count_integrity)
    monkeypatch.setattr(reader_mod, "check", count_check)
    monkeypatch.setattr(reader_mod, "private_copy", count_copy)

    with Reader(root, ASSAY, database=CATALOG) as r:
        # Constructor hashed once during snapshot (1 integrity + 1 private_copy), 0 redundant rehashes!
        assert len(integrity_calls) == 1
        assert copy_calls == [catalog_path]
        assert check_calls == []
        # Query still verifies original files before AND after SQL.
        assert r.query("FROM observations") == [{"depth": 12}]
        assert len(integrity_calls) == 3
        assert check_calls == [catalog_path, catalog_path]
