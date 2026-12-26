"""Positive-control regression tests for wave-3 round-2 cross-lab review findings."""

from __future__ import annotations

import errno
import fcntl
import io
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import test_native_activation as _native
import test_paired_reader as _pairing
from test_hifi_lab import LR, PREFIX, _sync_lab
from test_native_activation import (
    ASSAY,
    EMPTY,
    MANIFEST,
    package,
    sync,
    target,
)
from test_sync_integration import _manifest, _run

from genome_sync import activation, cli, controls, hifi_lab, transaction
from genome_sync.activation import collect, guides, open_store
from genome_sync.reader import verify
from genome_sync.storage import (
    BASE,
    GUIDE,
    SELECTOR,
    Refused,
    decode,
    encode,
    load,
    sha,
)

active = _native.active
delivery_bytes = _native.delivery_bytes
first_store = _native.first_store


def _make_legacy_orphan(root: Path, install_id: str) -> tuple[Path, Path]:
    """Create a realistic legacy sealed generation + bundle (no owned.json)."""
    descriptor = load(root / SELECTOR)
    current = descriptor["active_results"][ASSAY]
    src_gen = target(root, ASSAY, current)
    src_bundle = root / current["local_path"]
    orphan_gen = src_gen.with_name(install_id)
    orphan_bundle = src_bundle.with_name(install_id)
    shutil.copytree(src_gen, orphan_gen)
    shutil.copytree(src_bundle, orphan_bundle)
    counter = root / BASE / "sequence.json"
    next_seq = load(counter) + 1
    counter.write_bytes(encode(next_seq))
    receipt_path = orphan_gen / "install.json"
    receipt_path.chmod(0o600)
    receipt = dict(load(receipt_path), sequence=next_seq, root=orphan_gen.as_uri())
    receipt_path.write_bytes(encode(receipt))
    receipt_path.chmod(0o400)
    return orphan_gen, orphan_bundle


def test_upgraded_store_interrupted_candidate_without_owned_json(active, delivery_bytes):
    """Opus BLOCK #1 (trigger 1): a6b53287 store (no owned.json) + interrupted candidate.json upgrades cleanly."""
    client, root = active, active.destination
    package(client, delivery_bytes, 2)
    sync(
        client,
        fail="Download failed",
        environment={**client.environment, "FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "stage_a/result.tsv"},
    )
    cand2 = load(root / BASE / ASSAY / "candidate.json")["install_id"]
    assert (root / "results" / ASSAY / cand2).is_dir()
    # Simulate a store last written by a6b53287 (never created owned.json).
    (root / BASE / ASSAY / "owned.json").unlink(missing_ok=True)

    package(client, delivery_bytes, 3)
    res = _run(client, "--dest", str(root), "--only", "results", "--yes", client.donor)
    assert res.returncode == 0, res.stdout + res.stderr
    assert "Sync complete." in res.stdout
    assert not (root / "results" / ASSAY / cand2).exists()
    assert verify(root, ASSAY)["generation"] == 3
    assert not collect(root)


def test_upgraded_store_legacy_discard_interrupted_resumes_cleanly(active, monkeypatch):
    """Opus BLOCK #1 (trigger 2): interrupted GC on legacy generation persists ownership before discard."""
    root = active.destination
    old_id = "e" * 32
    orphan_gen, orphan_bundle = _make_legacy_orphan(root, old_id)
    (root / BASE / ASSAY / "owned.json").unlink(missing_ok=True)

    real_rmtree = activation.shutil.rmtree

    def die_before_bundle(name, *, dir_fd=None):
        if name == old_id:
            raise SystemExit(143)
        return real_rmtree(name, dir_fd=dir_fd)

    monkeypatch.setattr(activation.shutil, "rmtree", die_before_bundle)
    with pytest.raises(SystemExit):
        collect(root)
    monkeypatch.undo()

    # Generation was removed before interruption, bundle remains.
    assert not orphan_gen.exists()
    assert orphan_bundle.is_dir()
    # Next collect recognizes old_id from owned.json recorded prior to discard.
    assert not collect(root)
    assert not orphan_bundle.exists()


@pytest.mark.parametrize("kind", ["bare_lease", "placeholder_receipt", "wrong_install_id_receipt"])
def test_gc_rejects_unvalidated_receipt_and_bare_lease_markers(active, kind):
    """Astra B3: bare .reader.lock or unvalidated/unbound install.json must never authorize GC deletion."""
    root = active.destination
    current = load(root / SELECTOR)["active_results"][ASSAY]
    src_gen = target(root, ASSAY, current)
    fake_id = "c" * 32
    fake_gen = src_gen.with_name(fake_id)
    fake_gen.mkdir()
    fake_bundle = root / "results" / ASSAY / fake_id
    fake_bundle.mkdir(parents=True)
    sentinel = fake_bundle / "irreplaceable.txt"
    sentinel.write_bytes(b"keep-me")

    (fake_gen / ".reader.lock").touch()
    if kind == "placeholder_receipt":
        # Passes journal.check_anchors() (valid sequence/donor/journal_sha256)
        # while lacking schema, root binding, manifest.json, and receipt binding.
        counter = root / BASE / "sequence.json"
        next_seq = load(counter) + 1
        counter.write_bytes(encode(next_seq))
        active_receipt = load(src_gen / "install.json")
        (fake_gen / "install.json").write_bytes(
            encode({
                "sequence": next_seq,
                "donor_id": active_receipt["donor_id"],
                "journal_sha256": active_receipt["journal_sha256"],
            })
        )
    elif kind == "wrong_install_id_receipt":
        # Copied receipt bound to active's install_id (NOT fake_id), with valid sequence.
        shutil.copy2(src_gen / MANIFEST, fake_gen / MANIFEST)
        counter = root / BASE / "sequence.json"
        next_seq = load(counter) + 1
        counter.write_bytes(encode(next_seq))
        bad_receipt = dict(load(src_gen / "install.json"), sequence=next_seq)
        (fake_gen / "install.json").write_bytes(encode(bad_receipt))

    with pytest.raises(Refused, match="unowned"):
        collect(root)
    assert fake_gen.is_dir()
    assert sentinel.read_bytes() == b"keep-me"


def test_post_publish_gc_warns_on_foreign_dir_without_failing_sync(active, delivery_bytes):
    """Opus F5: post-publish GC warns and preserves foreign dir without failing an already-published sync."""
    client, root = active, active.destination
    foreign = root / "results" / ASSAY / "0123456789abcdef0123456789abcdef" / "notes"
    foreign.mkdir(parents=True)
    sentinel = foreign / "user.txt"
    sentinel.write_bytes(b"donor notes")

    # `local collect` still refuses unowned dirs explicitly.
    with pytest.raises(Refused, match="unowned"):
        collect(root)
    assert sentinel.read_bytes() == b"donor notes"

    # Post-publish sync warns and completes cleanly without deleting the foreign dir.
    package(client, delivery_bytes, 2)
    res = _run(client, "--dest", str(root), "--only", "results", "--yes", client.donor)
    assert res.returncode == 0, res.stdout + res.stderr
    assert "Sync complete." in res.stdout
    assert "unowned" in res.stderr
    assert sentinel.read_bytes() == b"donor notes"
    assert verify(root, ASSAY)["generation"] == 2


def test_trap_termination_preserves_ignored_sighup_under_nohup():
    """Opus F1: _trap_termination must not override SIG_IGN on SIGHUP (preserves nohup)."""
    helper = (
        "import os, signal, time\n"
        "from genome_sync.transaction import _trap_termination\n"
        "signal.signal(signal.SIGHUP, signal.SIG_IGN)\n"
        "with _trap_termination():\n"
        "    assert signal.getsignal(signal.SIGHUP) == signal.SIG_IGN\n"
        "    assert signal.getsignal(signal.SIGTERM) not in (signal.SIG_DFL, signal.SIG_IGN)\n"
        "    os.kill(os.getpid(), signal.SIGHUP)\n"
        "    time.sleep(0.05)\n"
        "    print('ALIVE', flush=True)\n"
    )
    res = subprocess.run(
        [sys.executable, "-c", helper],
        capture_output=True,
        text=True,
        check=False,
        timeout=15,
    )
    assert res.returncode == 0, res.stdout + res.stderr
    assert res.stdout.strip() == "ALIVE"


def test_lab_rollback_restores_when_selector_unreadable(fake_genome_sync, monkeypatch):
    """Astra B1 / Opus F3: unreadable selector during rollback must fail-safe restore and keep marker."""
    client = fake_genome_sync
    res = _run(client, "setup", "--dest", str(client.destination), "--only", "lab", "--yes", client.donor)
    assert res.returncode == 0, res.stdout + res.stderr
    root, prior = client.destination, _manifest(client)
    names = sorted(client.payloads)[:2]
    work = root / ".genome-download-tmp.selerr"
    work.mkdir()
    for name in names:
        (work / Path(name).name).write_bytes(b"replacement-bytes")
    (work / "replacements.tsv").write_text("".join(f"{name}\t{work / Path(name).name}\n" for name in names))

    real_load = transaction.load

    def fail_selector(path):
        if Path(path).name == SELECTOR:
            raise OSError(errno.EIO, "transient selector read error")
        return real_load(path)

    monkeypatch.setattr(transaction, "load", fail_selector)
    with pytest.raises(Refused, match="abort"), transaction.replacing(root, work, prior):
        assert all((root / name).read_bytes() == b"replacement-bytes" for name in names)
        raise Refused("abort")

    # Fail-safe restored all original lab files instead of skipping rollback.
    assert all((root / name).read_bytes() == client.payloads[name] for name in names)
    # Selector was indeterminate, so rollback marker stays to prevent destructive cleanup.
    assert (work / ".genome-rollback-keep").is_file()


def test_lab_rollback_preserves_backups_across_shell_cleanup(fake_genome_sync, monkeypatch):
    """Astra B1 / Opus F3: failed restore keeps .old + marker and download-genome.sh cleanup() preserves TEMP_ROOT."""
    client = fake_genome_sync
    res = _run(client, "setup", "--dest", str(client.destination), "--only", "lab", "--yes", client.donor)
    assert res.returncode == 0, res.stdout + res.stderr
    root, prior = client.destination, _manifest(client)
    names = sorted(client.payloads)[:2]
    work = root / ".genome-download-tmp.keep01"
    work.mkdir()
    (work / ".genome-sync-temp").write_bytes(b"genome-sync-temp/v1\n")
    for name in names:
        (work / Path(name).name).write_bytes(b"replacement-bytes")
    (work / "replacements.tsv").write_text("".join(f"{name}\t{work / Path(name).name}\n" for name in names))

    real_replace = os.replace
    fail_name = Path(names[0]).name
    rolling_back = False

    def fail_one_restore(src, dst, *, src_dir_fd=None, dst_dir_fd=None):
        if rolling_back and dst == fail_name:
            raise OSError(errno.EACCES, "restore denied")
        return real_replace(src, dst, src_dir_fd=src_dir_fd, dst_dir_fd=dst_dir_fd)

    monkeypatch.setattr(os, "replace", fail_one_restore)
    with pytest.raises(Refused, match="abort"), transaction.replacing(root, work, prior):
        rolling_back = True
        raise Refused("abort")
    monkeypatch.undo()

    kept_backup = work / f"{fail_name}.old"
    assert kept_backup.read_bytes() == client.payloads[names[0]]
    assert (work / ".genome-rollback-keep").is_file()

    # Extract the real cleanup() function from download-genome.sh and verify it refuses to rm -rf TEMP_ROOT.
    script_text = (Path(transaction.__file__).with_name("download-genome.sh")).read_text(encoding="utf-8")
    match = re.search(r"^cleanup\(\) \{\n.*?\n\}\n", script_text, flags=re.MULTILINE | re.DOTALL)
    assert match is not None
    cleanup_fn = match.group(0)
    ctrl_dir = root.parent / "fake-ctrl"
    ctrl_dir.mkdir()
    bash_probe = (
        f"TEMP_ROOT={str(work)!r}\n"
        f"CONTROL_DIR={str(ctrl_dir)!r}\n"
        "DRY_ROOT=''\n"
        "Y=''; X=''\n"
        "stop_prefetch() { :; }\n"
        "report_closed() { return 1; }\n"
        "log_event() { :; }\n"
        "persist_log() { return 0; }\n"
        "say() { printf '%s\\n' \"$*\"; }\n"
        f"{cleanup_fn}\n"
        "cleanup\n"
    )
    run = subprocess.run(["bash", "-c", bash_probe], capture_output=True, text=True, check=False)
    assert run.returncode == 0, run.stdout + run.stderr
    assert kept_backup.read_bytes() == client.payloads[names[0]]
    assert (work / ".genome-rollback-keep").is_file()


def test_sweep_preserves_unknown_dirs_and_recovers_or_keeps_rollback_backups(fake_genome_sync, delivery_bytes):
    """Astra B2 / Opus F4: sweep requires strict naming + ownership marker and recovers/preserves .old backups."""
    client, root = fake_genome_sync, fake_genome_sync.destination
    res = _run(client, "setup", "--dest", str(root), "--only", "lab", "--yes", client.donor)
    assert res.returncode == 0, res.stdout + res.stderr
    package(client, delivery_bytes, 1)
    sync(client)

    # 1. Unknown user dir with 6+ char suffix (NO .genome-sync-temp marker) -> MUST survive.
    user_dir = root / ".genome-download-tmp.recovery-backup"
    user_dir.mkdir()
    user_file = user_dir / "precious.txt"
    user_file.write_bytes(b"user data")

    # 2. Too-short suffix (5 chars, EVEN WITH marker) -> MUST survive.
    short_dir = root / ".genome-download-tmp.ab123"
    short_dir.mkdir()
    (short_dir / ".genome-sync-temp").write_bytes(b"genome-sync-temp/v1\n")
    (short_dir / "keep.txt").write_bytes(b"short")

    # 3. Owned temp dir containing unmarked .old backup -> MUST survive.
    unresolved = root / ".genome-download-tmp.unres1"
    unresolved.mkdir()
    (unresolved / ".genome-sync-temp").write_bytes(b"genome-sync-temp/v1\n")
    unresolved_old = unresolved / "object.abc123.old"
    unresolved_old.write_bytes(b"orphaned backup")

    # 4. Owned abandoned transfer dir (no .old, no rollback marker) -> MUST be swept.
    abandoned = root / ".genome-download-tmp.aband1"
    abandoned.mkdir()
    (abandoned / ".genome-sync-temp").write_bytes(b"genome-sync-temp/v1\n")
    (abandoned / "partial.bin").write_bytes(b"junk")

    # 5. Simulated SIGKILL mid-replacing(): owned dir + valid .genome-rollback-keep + .old backup.
    lab_rel = min(client.payloads)
    original_bytes = (root / lab_rel).read_bytes()
    (root / lab_rel).write_bytes(b"uncommitted-new-lab-bytes")
    crashed = root / ".genome-download-tmp.crash1"
    crashed.mkdir()
    (crashed / ".genome-sync-temp").write_bytes(b"genome-sync-temp/v1\n")
    (crashed / "object.lab001.old").write_bytes(original_bytes)
    (crashed / ".genome-rollback-keep").write_bytes(
        encode({
            "schema": "genome-sync-rollback/v1",
            "prior_selector_sha256": sha((root / SELECTOR).read_bytes()),
            "entries": [{"rel": lab_rel, "backup": "object.lab001.old"}],
        })
    )

    # Run results-only sync so lab files wouldn't be re-downloaded; sweep itself must restore lab_rel.
    sync(client)

    assert user_file.read_bytes() == b"user data"
    assert (short_dir / "keep.txt").read_bytes() == b"short"
    assert unresolved_old.read_bytes() == b"orphaned backup"
    assert not abandoned.exists()
    assert (root / lab_rel).read_bytes() == original_bytes
    assert not crashed.exists()


def test_cli_query_delivers_stdout_inside_exclusive_visibility_lock(active, monkeypatch):
    """Astra B4: CLI stdout write must occur BEFORE releasing the exclusive visibility lock."""
    root = active.destination
    lock_held_during_write: list[bool] = []
    captured: list[str] = []

    class LockProbingStdout(io.StringIO):
        def write(self, s: str) -> int:
            if s.strip():
                with open(root / BASE / ".visibility", "rb") as probe:
                    try:
                        fcntl.flock(probe.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    except BlockingIOError:
                        lock_held_during_write.append(True)
                    else:
                        fcntl.flock(probe.fileno(), fcntl.LOCK_UN)
                        lock_held_during_write.append(False)
                captured.append(s)
            return super().write(s)

    monkeypatch.setattr(sys, "stdin", io.StringIO("SELECT 1 AS ok"))
    monkeypatch.setattr(sys, "stdout", LockProbingStdout())
    with pytest.raises(SystemExit) as exc:
        cli._query([str(root), ASSAY])
    assert exc.value.code == 0
    assert lock_held_during_write == [True]
    assert json.loads("".join(captured))["rows"] == [{"ok": 1}]
    # Lock is released once _query exits.
    with open(root / BASE / ".visibility", "rb") as probe:
        fcntl.flock(probe.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(probe.fileno(), fcntl.LOCK_UN)


def test_cli_query_failed_stdout_preserves_cursor_first_query_and_changes(active, delivery_bytes):
    """Astra B5 / Opus F2: broken stdout pipe must not advance cursor or lose first_query / changes."""
    client, root = active, active.destination

    # 1. First query with closed stdout pipe -> fails, does NOT consume first_query.
    rfd, wfd = os.pipe()
    os.close(rfd)
    try:
        failed_first = subprocess.run(
            [client.command, "query", str(root), ASSAY],
            env=client.environment,
            input="SELECT 1 AS ok",
            text=True,
            stdout=wfd,
            stderr=subprocess.PIPE,
            check=False,
        )
    finally:
        os.close(wfd)
    assert failed_first.returncode == 1
    assert "failed to write query output" in failed_first.stderr

    ok_first = subprocess.run(
        [client.command, "query", str(root), ASSAY],
        env=client.environment,
        input="SELECT 1 AS ok",
        text=True,
        capture_output=True,
        check=True,
    )
    first_data = json.loads(ok_first.stdout)
    assert first_data["rows"] == [{"ok": 1}]
    assert first_data["freshness"]["first_query"] is True

    # 2. New release synced, then stdout fails -> next query STILL receives the release change notice.
    package(client, delivery_bytes, 2)
    sync(client)

    rfd, wfd = os.pipe()
    os.close(rfd)
    try:
        failed_second = subprocess.run(
            [client.command, "query", str(root), ASSAY],
            env=client.environment,
            input="SELECT 1 AS ok",
            text=True,
            stdout=wfd,
            stderr=subprocess.PIPE,
            check=False,
        )
    finally:
        os.close(wfd)
    assert failed_second.returncode == 1

    ok_second = subprocess.run(
        [client.command, "query", str(root), ASSAY],
        env=client.environment,
        input="SELECT 1 AS ok",
        text=True,
        capture_output=True,
        check=True,
    )
    second_data = json.loads(ok_second.stdout)
    assert second_data["freshness"]["first_query"] is False
    changes = second_data["freshness"]["changes"]
    assert [(c["previous"]["generation"], c["release"]["generation"]) for c in changes] == [(1, 2)]


def test_first_run_validation_refusal_leaves_atomic_temp_untouched(fake_genome_sync, delivery_bytes):
    """Astra F1: validate_unselected(cleanup=True) must not delete .genome-temp-<32hex> before refusal."""
    client, root = fake_genome_sync, fake_genome_sync.destination
    root.mkdir(parents=True, exist_ok=True)
    package(client, delivery_bytes, 1)

    temp_low = root / (".genome-temp-" + "0" * 32)
    temp_high = root / (".genome-temp-" + "f" * 32)
    foreign_file = root / "mid-user-notes.txt"
    temp_low.write_bytes(b"temp-low")
    temp_high.write_bytes(b"temp-high")
    foreign_file.write_bytes(b"precious")

    state = controls.origin(root, client.donor)
    with pytest.raises(Refused, match="was in this folder before genome-sync"):
        controls.validate_unselected(root, state, cleanup=True)
    assert temp_low.read_bytes() == b"temp-low"
    assert temp_high.read_bytes() == b"temp-high"
    assert foreign_file.read_bytes() == b"precious"

    # Also verify full first-run sync leaves every file untouched on refusal.
    sync(client, fail="was in this folder before genome-sync")
    assert temp_low.read_bytes() == b"temp-low"
    assert temp_high.read_bytes() == b"temp-high"
    assert foreign_file.read_bytes() == b"precious"

    # Foreign .genome-download-tmp.* without ownership marker is also refused on first run.
    foreign_file.unlink()
    foreign_tmp = root / ".genome-download-tmp.recovery-backup"
    foreign_tmp.mkdir()
    (foreign_tmp / "keep.txt").write_bytes(b"backup")
    sync(client, fail="was in this folder before genome-sync")
    assert (foreign_tmp / "keep.txt").read_bytes() == b"backup"
    assert temp_low.read_bytes() == b"temp-low"
    assert temp_high.read_bytes() == b"temp-high"


def test_hifi_guide_explains_callset_mismatch_and_missing_catalog(tmp_path):
    """Astra F2 / Opus F6: START_HERE.md handles callset_mismatch and distinguishes missing donor.duckdb."""
    work = tmp_path / "hifi"
    work.mkdir()
    client = _pairing.make_fake_genome_sync(work)
    _pairing.publish(client, work / "lr", LR)
    sync(client)
    root = client.destination

    # Case 1: Complete HiFi lab with mismatched gVCF and NO CRAM/BAM reads -> callset_mismatch.
    _sync_lab(client, {PREFIX + "s.g.vcf.gz": b"mismatched-gvcf"})
    descriptor = _manifest(client)
    lr_manifest = decode((root / descriptor["active_results"][LR]["local_path"] / "v6/manifest.json").read_bytes())
    assessment = hifi_lab.assess_lab(root, descriptor, lr_manifest, EMPTY, has_catalog=True)
    assert assessment.status == "callset_mismatch"

    guide_text = (root / GUIDE).read_text()
    assert "## Inspect HiFi lab records" not in guide_text
    assert "## Inspect HiFi reads" not in guide_text
    assert "samtools view" not in guide_text
    assert "## HiFi lab files unavailable" in guide_text
    assert "does not match" in guide_text
    assert "incomplete or could not be verified" not in guide_text

    # Case 2: Matching gVCF, NO reads, NO donor.duckdb catalog -> missing_catalog (distinct from mismatch).
    matching_calls = sha(b"matching-calls")
    lr_manifest_matching = {
        **lr_manifest,
        "assay_bindings": {
            **lr_manifest["assay_bindings"],
            "HIFI": {**lr_manifest["assay_bindings"]["HIFI"], "calls_sha256": matching_calls},
        },
    }
    _sync_lab(client, {PREFIX + "s.g.vcf.gz": b"matching-calls"})
    descriptor2 = _manifest(client)
    assessment2 = hifi_lab.assess_lab(root, descriptor2, lr_manifest_matching, EMPTY, has_catalog=False)
    assert assessment2.status == "missing_catalog"

    # Regenerate START_HERE.md without donor.duckdb in descriptor files and with matching calls_sha256.
    base = descriptor2["active_results"][LR]["local_path"]
    no_cat_files = {k: v for k, v in descriptor2["files"].items() if k != f"{base}/donor.duckdb"}
    manifest_bytes = encode(lr_manifest_matching)
    manifest_path = root / base / "v6/manifest.json"
    manifest_path.chmod(0o600)
    manifest_path.write_bytes(manifest_bytes)
    descriptor_no_cat = {
        **descriptor2,
        "files": {
            **no_cat_files,
            f"{base}/v6/manifest.json": {"sha256": sha(manifest_bytes), "size": len(manifest_bytes)},
        },
        "active_results": {
            **descriptor2["active_results"],
            LR: {
                **descriptor2["active_results"][LR],
                "identity": {
                    **descriptor2["active_results"][LR]["identity"],
                    "manifest_sha256": sha(manifest_bytes),
                },
            },
        },
    }
    chain = open_store(root).replay()
    guides(root, descriptor_no_cat, state=chain[next(reversed(chain))])
    guide_no_cat = (root / GUIDE).read_text()
    assert "## HiFi lab files unavailable" in guide_no_cat
    assert "donor.duckdb" in guide_no_cat
    assert "does not match" not in guide_no_cat


def test_first_sync_upgrade_accepts_unmarked_legacy_mktemp_dir_and_rejects_foreign(
    fake_genome_sync, delivery_bytes, tmp_path
):
    """Opus R2 BLOCK: killed a6b53287 first sync leaves unmarked 6-alnum mktemp dir; upgrade must resume without sweeping it."""
    client, root = fake_genome_sync, fake_genome_sync.destination
    package(client, delivery_bytes, 1)

    # Simulate a killed a6b53287 first results sync: journal + candidate + partial results,
    # no owned.json, no selector, and an unmarked 6-alnum .genome-download-tmp.EtwKiT dir.
    sync(
        client,
        fail="Download failed",
        environment={**client.environment, "FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "stage_a/result.tsv"},
    )
    (root / BASE / ASSAY / "owned.json").unlink(missing_ok=True)
    legacy_tmp = root / ".genome-download-tmp.EtwKiT"
    legacy_tmp.mkdir()
    legacy_file = legacy_tmp / "object.a1B2c3"
    legacy_file.write_bytes(b"partial-a6b53287-download")

    # Upgraded client resumes first results sync cleanly and leaves unmarked legacy dir untouched.
    res = _run(client, "--dest", str(root), "--only", "results", "--yes", client.donor)
    assert res.returncode == 0, res.stdout + res.stderr
    assert "Sync complete." in res.stdout
    assert verify(root, ASSAY)["generation"] == 1
    assert legacy_file.read_bytes() == b"partial-a6b53287-download"

    # On a fresh unselected folder, validate_unselected accepts real 6-alnum dirs
    # (pre-journal / pre-marker crash window) but still rejects foreign names, files, and symlinks.
    fresh = tmp_path / "fresh"
    fresh.mkdir()
    state = controls.origin(fresh, client.donor)

    # Real 6-alnum dir without marker -> accepted and left intact even with cleanup=True.
    ok_dir = fresh / ".genome-download-tmp.EtwKiT"
    ok_dir.mkdir()
    (ok_dir / "part.bin").write_bytes(b"keep")
    controls.validate_unselected(fresh, state, cleanup=True)
    assert (ok_dir / "part.bin").read_bytes() == b"keep"
    shutil.rmtree(ok_dir)

    # Non-6-alnum directory names without marker -> rejected as foreign.
    for bad_name in (
        ".genome-download-tmp.recovery-backup",
        ".genome-download-tmp.ab123",
        ".genome-download-tmp.ab12345",
        ".genome-download-tmp.ab12_3",
        ".genome-download-tmp.ab12-3",
    ):
        bad_dir = fresh / bad_name
        bad_dir.mkdir()
        (bad_dir / "keep.txt").write_bytes(b"precious")
        with pytest.raises(Refused, match="was in this folder before genome-sync"):
            controls.validate_unselected(fresh, state, cleanup=True)
        assert (bad_dir / "keep.txt").read_bytes() == b"precious"
        shutil.rmtree(bad_dir)

    # Regular file with 6-alnum name -> rejected as foreign.
    bad_file = fresh / ".genome-download-tmp.EtwKiT"
    bad_file.write_bytes(b"not-a-dir")
    with pytest.raises(Refused, match="was in this folder before genome-sync"):
        controls.validate_unselected(fresh, state, cleanup=True)
    assert bad_file.read_bytes() == b"not-a-dir"
    bad_file.unlink()

    # Symlink to a directory with 6-alnum name -> rejected as foreign without touching target.
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "keep.txt").write_bytes(b"outside")
    bad_link = fresh / ".genome-download-tmp.EtwKiT"
    bad_link.symlink_to(outside)
    with pytest.raises(Refused, match="was in this folder before genome-sync"):
        controls.validate_unselected(fresh, state, cleanup=True)
    assert (outside / "keep.txt").read_bytes() == b"outside"


def test_rebind_recovers_pending_lab_rollback_before_rewriting_selector(
    fake_genome_sync, delivery_bytes, monkeypatch
):
    """Opus R2 F1: local rebind recovers pending .genome-rollback-keep/.old swaps before changing selector digest."""
    client, root = fake_genome_sync, fake_genome_sync.destination
    res = _run(client, "setup", "--dest", str(root), "--only", "lab", "--yes", client.donor)
    assert res.returncode == 0, res.stdout + res.stderr
    package(client, delivery_bytes, 1)
    sync(client)

    lab_a, lab_b = sorted(client.payloads)[:2]
    orig_a = (root / lab_a).read_bytes()
    orig_b = (root / lab_b).read_bytes()
    before_sha = sha((root / SELECTOR).read_bytes())

    # Simulate SIGKILL mid-swap: lab_a was moved to .old and is missing on disk;
    # lab_b was overwritten with uncommitted replacement bytes while its .old holds orig_b.
    crashed = root / ".genome-download-tmp.rebnd1"
    crashed.mkdir()
    (crashed / ".genome-sync-temp").write_bytes(b"genome-sync-temp/v1\n")
    (root / lab_a).unlink()
    (crashed / "object.laba01.old").write_bytes(orig_a)
    (root / lab_b).write_bytes(b"uncommitted-new-lab-b")
    (crashed / "object.labb02.old").write_bytes(orig_b)
    (crashed / ".genome-rollback-keep").write_bytes(
        encode({
            "schema": "genome-sync-rollback/v1",
            "prior_selector_sha256": before_sha,
            "entries": [
                {"rel": lab_a, "backup": "object.laba01.old"},
                {"rel": lab_b, "backup": "object.labb02.old"},
            ],
        })
    )

    activation.rebind(root)

    after_sha = sha((root / SELECTOR).read_bytes())
    assert after_sha != before_sha
    assert (root / lab_a).read_bytes() == orig_a
    assert (root / lab_b).read_bytes() == orig_b
    assert not crashed.exists()

    # Follow-up results-only sync (which runs sweep) succeeds with both lab files intact.
    sync(client)
    assert (root / lab_a).read_bytes() == orig_a
    assert (root / lab_b).read_bytes() == orig_b

    # Fail-closed: if restoring a pending rollback fails, rebind must refuse without mutating selector.
    post_sync_sha = sha((root / SELECTOR).read_bytes())
    lab_c = sorted(client.payloads)[2]
    orig_c = (root / lab_c).read_bytes()
    stuck = root / ".genome-download-tmp.rebnd2"
    stuck.mkdir()
    (stuck / ".genome-sync-temp").write_bytes(b"genome-sync-temp/v1\n")
    (root / lab_c).unlink()
    (stuck / "object.labc03.old").write_bytes(orig_c)
    (stuck / ".genome-rollback-keep").write_bytes(
        encode({
            "schema": "genome-sync-rollback/v1",
            "prior_selector_sha256": post_sync_sha,
            "entries": [{"rel": lab_c, "backup": "object.labc03.old"}],
        })
    )

    real_replace = os.replace

    def fail_restore(src, dst, *, src_dir_fd=None, dst_dir_fd=None):
        if src == "object.labc03.old":
            raise OSError(errno.EACCES, "restore denied")
        return real_replace(src, dst, src_dir_fd=src_dir_fd, dst_dir_fd=dst_dir_fd)

    monkeypatch.setattr(os, "replace", fail_restore)
    with pytest.raises(Refused, match="unresolved lab rollback"):
        activation.rebind(root)
    monkeypatch.undo()

    # Selector digest stayed unchanged and backup survived; retrying rebind now recovers cleanly.
    assert sha((root / SELECTOR).read_bytes()) == post_sync_sha
    assert (stuck / "object.labc03.old").read_bytes() == orig_c
    assert (stuck / ".genome-rollback-keep").is_file()

    activation.rebind(root)
    assert (root / lab_c).read_bytes() == orig_c
    assert not stuck.exists()


def test_collect_prune_recovers_pending_lab_rollback_before_rewriting_selector(
    fake_genome_sync, delivery_bytes
):
    """Class-level check: local collect --prune also recovers pending lab rollbacks before rewriting selector."""
    from conftest import _write_lab_snapshot

    client, root = fake_genome_sync, fake_genome_sync.destination
    res = _run(client, "setup", "--dest", str(root), "--only", "lab", "--yes", client.donor)
    assert res.returncode == 0, res.stdout + res.stderr
    package(client, delivery_bytes, 1)
    sync(client)

    # Drop one remote lab file so the next lab sync moves it into _retained/.
    remaining = dict(sorted(client.payloads.items())[1:])
    remote_root = Path(client.environment["FAKE_B2_ROOT"])
    _write_lab_snapshot(remote_root, client.donor, remaining)
    res_lab = _run(client, "--dest", str(root), "--only", "lab", "--yes", client.donor)
    assert res_lab.returncode == 0, res_lab.stdout + res_lab.stderr
    assert load(root / SELECTOR)["retained_files"]

    lab_keep = min(remaining)
    orig_keep = (root / lab_keep).read_bytes()
    before_sha = sha((root / SELECTOR).read_bytes())

    crashed = root / ".genome-download-tmp.prune1"
    crashed.mkdir()
    (crashed / ".genome-sync-temp").write_bytes(b"genome-sync-temp/v1\n")
    (root / lab_keep).unlink()
    (crashed / "object.keep01.old").write_bytes(orig_keep)
    (crashed / ".genome-rollback-keep").write_bytes(
        encode({
            "schema": "genome-sync-rollback/v1",
            "prior_selector_sha256": before_sha,
            "entries": [{"rel": lab_keep, "backup": "object.keep01.old"}],
        })
    )

    assert not collect(root, prune=True)
    assert sha((root / SELECTOR).read_bytes()) != before_sha
    assert (root / lab_keep).read_bytes() == orig_keep
    assert not crashed.exists()

    sync(client)
    assert (root / lab_keep).read_bytes() == orig_keep
