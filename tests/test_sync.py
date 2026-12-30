"""The pure-Python sync: B2 access, altered copies, saved setup, symlinks and interruptions."""

from __future__ import annotations

import errno
import hashlib
import json
import os
import shutil
import signal
import stat
import subprocess
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
from b2sdk.v3 import B2Api, B2HttpApiConfig, InMemoryAccountInfo, RawSimulator
from conftest import (
    SETUP_KEYS,
    TEST_PUBKEYS,
    FakeRemote,
    publish_generation,
    publish_withdrawal,
    run_cli,
    withdrawn,
)

from genome_sync import cli, config, storage, store, sync
from genome_sync.storage import BUCKET, DB, GENERATIONS_DIR, GUIDE, REPORT, Refused


@pytest.fixture
def saved(fake_genome_sync, monkeypatch):
    """A client that is already activated."""
    for name in ("XDG_CONFIG_HOME", "XDG_STATE_HOME"):
        monkeypatch.setenv(name, fake_genome_sync.environment[name])
    config.save(config.Config("tester", str(fake_genome_sync.destination), "fake-id", "fake-key"))
    return fake_genome_sync


def remote_file(client, suffix: str) -> Path:
    [path] = [p for p in (Path(client.environment["FAKE_B2_ROOT"]) / "tester").rglob("*") if p.name == suffix]
    return path


# --- the real B2 client, against the simulator that ships with b2sdk


@pytest.fixture
def b2(monkeypatch):
    """A B2 account with two donors. Returns a function that makes a scoped key."""
    import b2sdk.v3

    simulator: list[RawSimulator] = []

    def raw(http):
        if not simulator:
            simulator.append(RawSimulator(http))
        return simulator[0]

    settings = B2HttpApiConfig(_raw_api_class=raw)
    owner = B2Api(InMemoryAccountInfo(), api_config=settings)
    account_id, master_key = owner.session.raw_api.create_account()
    owner.authorize_account(application_key_id=account_id, application_key=master_key, realm="production")
    bucket = owner.create_bucket(BUCKET, "allPrivate")
    for name, data in (("tester/CURRENT.json", b"mine"), ("tester/labs/x/r.cram", b"R" * 5000),
                       ("tester2/CURRENT.json", b"other donor"), ("tester/large.json", b"L" * (17 << 20))):
        bucket.upload_bytes(data, name)
    monkeypatch.setattr(b2sdk.v3, "B2Api", lambda info, **options: B2Api(info, api_config=settings, **options))

    def scoped(prefix: str) -> tuple[str, str]:
        key = owner.create_key(["listBuckets", "listFiles", "readFiles"], "donor", bucket_ids=[bucket.id_], name_prefix=prefix)
        return key.id_, key.application_key

    return scoped


def test_remote_reads_only_its_own_prefix(b2, tmp_path):
    access = b2("tester/")
    remote = sync.Remote("tester", *access, jobs=2)
    assert remote.sizes() == {"CURRENT.json": 4, "labs/x/r.cram": 5000, "large.json": 17 << 20}
    assert remote.read("CURRENT.json") == b"mine"
    assert remote.current_unchanged()
    remote.current_id = "different"
    assert not remote.current_unchanged()
    seen: list[int] = []
    remote.fetch("labs/x/r.cram", tmp_path / "r", seen.append)
    assert (tmp_path / "r").read_bytes() == b"R" * 5000 and seen[-1] == 5000

    with pytest.raises(Refused, match="invalid large.json size"):
        remote.read("large.json")
    with pytest.raises(Refused, match="B2 failed while reading missing.json"):
        remote.read("missing.json")
    # The same key opens nothing of another donor.
    other = sync.Remote("tester2", *access)
    with pytest.raises(Refused, match="access denied"):
        other.sizes()
    with pytest.raises(Refused, match="access denied"):
        sync.Remote("tester", access[0], "wrong-key")


# --- altered copies


@pytest.mark.parametrize("name", ["genome.duckdb.zst", "donor_report.txt", "report_items.json", "reads.cram", "manifest.json"])
@pytest.mark.parametrize("change", ["flip", "truncate"])
def test_an_altered_remote_copy_is_never_installed(saved, name, change):
    path = remote_file(saved, name)
    data = path.read_bytes()
    path.write_bytes(data[:-1] if change == "truncate" else data[:-1] + bytes([data[-1] ^ 1]))
    run = run_cli(saved, "sync", "--yes")
    assert run.returncode == 1 and "Traceback" not in run.stderr, run.stdout + run.stderr
    assert not (saved.destination / REPORT).exists() and not (saved.destination / "labs").exists()
    assert store.load_local_state(saved.destination)["status"] == "WAITING"

    path.write_bytes(data)
    assert run_cli(saved, "sync", "--yes").returncode == 0
    assert store.verify_local(saved.destination, pubkeys=TEST_PUBKEYS)["generation"] == 1


@pytest.mark.parametrize("name", ["genome.duckdb", "donor_report.txt", "root report"])
def test_an_altered_local_copy_fails_verify_and_the_next_sync_repairs_it(saved, name):
    assert run_cli(saved, "sync", "--yes").returncode == 0
    root = saved.destination
    folder = store.generation_dir(root, store.load_local_state(root)["active_prefix"])
    path = root / REPORT if name == "root report" else folder / name
    folder.chmod(0o700)
    path.chmod(0o600)
    data = path.read_bytes()
    path.write_bytes(data[:-1] + bytes([data[-1] ^ 1]))
    failed = run_cli(saved, "local", "verify", str(root))
    assert failed.returncode == 1 and "SHA-256 mismatch" in failed.stderr
    assert run_cli(saved, "sync", "--yes").returncode == 0
    assert run_cli(saved, "local", "verify", str(root)).returncode == 0
    assert path.read_bytes() == data


# --- the saved setup


def test_symlinked_config_home_and_destination(saved, tmp_path):
    """A dotfiles manager can own ~/.config, the config file or the data folder."""
    base = Path(saved.environment["XDG_CONFIG_HOME"])
    dotfiles = tmp_path / "dotfiles"
    base.rename(dotfiles)
    base.symlink_to(dotfiles)
    real_file = tmp_path / "vault.json"
    (dotfiles / "genome-sync/config.json").rename(real_file)
    saved.config_file.symlink_to(real_file)
    drive = tmp_path / "drive"
    drive.mkdir()
    saved.destination.symlink_to(drive)

    run = run_cli(saved, "sync", "--yes")
    assert run.returncode == 0, run.stderr
    assert (drive / REPORT).is_file()
    assert run_cli(saved, "local", "verify", str(saved.destination)).returncode == 0
    assert run_cli(saved, "query", str(saved.destination), stdin="SELECT 1 AS ok").returncode == 0

    other = tmp_path / "other"
    other.mkdir()
    assert run_cli(saved, "destination", str(other)).returncode == 0
    assert saved.config_file.is_symlink() and base.is_symlink()
    assert json.loads(real_file.read_bytes())["destination"] == str(other)
    assert real_file.stat().st_mode & 0o777 == 0o600


def test_config_is_made_private_and_survives_a_failed_write(saved, monkeypatch):
    saved.config_file.chmod(0o644)
    before = config.load()
    assert saved.config_file.stat().st_mode & 0o777 == 0o600
    monkeypatch.setattr("os.replace", lambda *_: (_ for _ in ()).throw(OSError("disk full")))
    with pytest.raises(OSError, match="disk full"):
        config.save(config.Config("tester", "/elsewhere", "new", "new"))
    assert config.load() == before and [p.name for p in saved.config_file.parent.iterdir()] == ["config.json"]


def test_status_and_destination(saved, tmp_path):
    shown = run_cli(saved, "status")
    assert "release=not downloaded" in shown.stdout and "access=saved" in shown.stdout
    assert "fake-key" not in shown.stdout + shown.stderr
    assert run_cli(saved, "sync", "--yes").returncode == 0
    assert "release=ACTIVE\ngeneration=1\n" in run_cli(saved, "status").stdout

    missing = run_cli(saved, "destination", str(tmp_path / "missing"))
    assert missing.returncode == 1 and "does not exist" in missing.stderr
    config.save(config.Config("another", str(tmp_path), "id", "key"))
    taken = run_cli(saved, "destination", str(saved.destination))
    assert taken.returncode == 1 and "belongs to another donor" in taken.stderr


def test_environment_keys_replace_saved_access_for_one_run(saved, monkeypatch):
    used = []
    original = cli.config.load

    class Spy:
        def __init__(self, donor, key_id, application_key, **_):
            used.append((donor, key_id, application_key))
            raise Refused("stop here")

    def run(*args, env=None):
        with monkeypatch.context() as patch:
            patch.setattr("conftest.FakeRemote", Spy)
            return run_cli(saved, *args, env=env)

    before = saved.config_file.read_bytes()
    run("sync")
    run("sync", env=SETUP_KEYS)
    run("sync", "--dest", str(saved.destination), "one-off", env=SETUP_KEYS)
    keys = tuple(SETUP_KEYS.values())
    assert used == [("tester", "fake-id", "fake-key"), ("tester", *keys), ("one-off", *keys)]
    assert saved.config_file.read_bytes() == before and original() is not None
    half = run("sync", env={"B2_APPLICATION_KEY_ID": "x"})
    assert half.returncode == 1 and "set both" in half.stderr
    bare = run("one-off")
    assert bare.returncode == 1 and "needs B2_APPLICATION_KEY_ID" in bare.stderr
    assert run("sync", "../escape", env=SETUP_KEYS).returncode == 1 and len(used) == 3


def test_an_unmanaged_file_is_never_replaced(saved):
    mine = saved.destination / "labs/sr_1/reads.cram"
    mine.parent.mkdir(parents=True)
    mine.write_bytes(b"my own file")
    run = run_cli(saved, "sync", "--yes")
    assert run.returncode == 1 and "not managed by genome-sync" in run.stderr
    assert mine.read_bytes() == b"my own file"


def test_more_workers_than_files(saved):
    """Many parallel downloads each land in their own path, with plain progress lines."""
    labs = {f"labs/sr_{n}/reads.bam": (f"sr_{n}", b"READS%d" % n * 50, b"INDEX%d" % n) for n in range(1, 4)}
    assays = [{"assay_id": f"sr_{n}", "platform": "illumina_sr", "calls_sha256": str(n) * 64} for n in range(1, 4)]
    publish_generation(Path(saved.environment["FAKE_B2_ROOT"]), labs=labs, assays=assays)
    run = run_cli(saved, "sync", "--yes", "--jobs", "8")
    assert run.returncode == 0, run.stdout + run.stderr
    assert "[9/9]" in run.stdout and "\r" not in run.stdout
    assert all((saved.destination / rel).read_bytes() == data for rel, (_, data, _) in labs.items())
    assert not sync.staged_labs(saved.destination).exists()
    again = run_cli(saved, "sync", "--yes")
    assert "Changes: 0 new, 0 replaced, 9 unchanged" in again.stdout


# --- withdrawal


def withdraw(client, *, control_seq: int = 2) -> bytes:
    """Publish a withdrawal of generation 1."""
    remote = Path(client.environment["FAKE_B2_ROOT"])
    [folder] = (remote / "tester").glob("g1-*")
    digest = hashlib.sha256((folder / "manifest.json").read_bytes()).hexdigest()
    return publish_withdrawal(
        remote, control_seq=control_seq, minimum_generation=2, withdrawn_generations=[withdrawn(1, digest)]
    )


@pytest.mark.parametrize("stuck", [DB, REPORT])
def test_a_withdrawn_file_that_cannot_be_deleted_is_an_error_until_it_is_gone(saved, monkeypatch, stuck):
    """EACCES once looked like a busy lock, so gc and sync reported success over withdrawn files."""
    root = saved.destination
    assert run_cli(saved, "sync", "--yes").returncode == 0
    folder = store.generation_dir(root, store.load_local_state(root)["active_prefix"])
    withdraw(saved)
    unlink = os.unlink

    def refuse(path, *args, **kwargs):
        if Path(path).name == stuck:
            raise PermissionError(errno.EACCES, "Permission denied", str(path))
        unlink(path, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(os, "unlink", refuse)
        for command in (("sync", "--yes"), ("sync", "--yes", "--only", "lab"), ("local", "gc", str(root))):
            run = run_cli(saved, *command)
            assert run.returncode == 1 and "could not be deleted" in run.stderr, (command, run.stdout, run.stderr)
            assert (folder.name if stuck == DB else REPORT) in run.stderr and "removed_generations" not in run.stdout
            # The withdrawal itself is on record, so nothing can be read through the client.
            assert store.load_local_state(root)["status"] == "WITHDRAWN"
            assert "WITHDRAWN" in (root / GUIDE).read_text(encoding="utf-8")
            assert run_cli(saved, "query", str(root), stdin="SELECT 1").returncode == 3
        # One stuck file does not protect the others.
        assert (folder / DB).exists() == (stuck == DB) and (root / REPORT).exists() == (stuck == REPORT)
        assert not (folder / "report_items.json").exists()

    done = run_cli(saved, "local", "gc", str(root))
    assert done.returncode == 0, done.stderr
    assert not folder.exists() and not (root / REPORT).exists()


def test_a_leftover_of_a_replaced_release_is_retried_by_the_next_sync(saved, monkeypatch):
    """The state is ACTIVE again by then, and a lab-only sync never activates results."""
    root = saved.destination
    assert run_cli(saved, "sync", "--yes").returncode == 0
    old = store.generation_dir(root, store.load_local_state(root)["active_prefix"])
    publish_generation(Path(saved.environment["FAKE_B2_ROOT"]), generation=2)
    rmtree = shutil.rmtree

    def refuse(path, *args, **kwargs):
        if Path(path) == old:
            kwargs["onexc"](os.rmdir, str(path), PermissionError(errno.EACCES, "Permission denied", str(path)))
        else:
            rmtree(path, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(shutil, "rmtree", refuse)
        assert run_cli(saved, "sync", "--yes").returncode == 1
        state = store.load_local_state(root)
        assert state["active_generation"] == 2 and old.name in state["owned_generations"] and old.exists()
        assert run_cli(saved, "sync", "--yes", "--only", "lab").returncode == 1
    assert run_cli(saved, "sync", "--yes", "--only", "lab").returncode == 0
    assert not old.exists() and store.load_local_state(root)["owned_generations"] == [state["active_prefix"]]


def test_gc_waits_for_another_cleanup_instead_of_skipping(saved):
    root = saved.destination
    assert run_cli(saved, "sync", "--yes").returncode == 0
    orphan = root / GENERATIONS_DIR / "g9-0123456789ab"
    orphan.mkdir()
    removed: list[str] = []
    thread = threading.Thread(target=lambda: removed.extend(store.reclaim_generations(root)))
    with store.control_lock(root):
        thread.start()
        thread.join(0.3)
        assert thread.is_alive() and orphan.exists()
    thread.join(10)
    assert removed == [orphan.name] and not orphan.exists()


def test_a_withdrawn_generation_that_cannot_be_read_is_never_taken_for_deleted(saved, monkeypatch):
    """os.path.lexists() turns EACCES into "absent". Cleanup then forgot the withdrawn results and succeeded."""
    root = saved.destination
    assert run_cli(saved, "sync", "--yes").returncode == 0
    folder = store.generation_dir(root, store.load_local_state(root)["active_prefix"])
    withdraw(saved)
    lstat = os.lstat

    def locked(path, *args, **kwargs):
        if not isinstance(path, int) and Path(path) == folder:
            raise PermissionError(errno.EACCES, "Permission denied", str(path))
        return lstat(path, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(os, "lstat", locked)
        assert not os.path.lexists(folder)  # the trap is set
        with pytest.raises(PermissionError):
            storage.exists(folder)
        for command in (("sync", "--yes"), ("local", "gc", str(root))):
            run = run_cli(saved, *command)
            assert run.returncode == 1 and folder.name in run.stderr, (command, run.stdout, run.stderr)
            state = store.load_local_state(root)
            assert state["status"] == "WITHDRAWN" and state["owned_generations"] == [folder.name]
    assert (folder / DB).is_file()
    assert run_cli(saved, "local", "gc", str(root)).returncode == 0
    assert not folder.exists() and store.load_local_state(root)["owned_generations"] == []


def refuse_to_delete_staging(patch) -> None:
    rmtree = shutil.rmtree

    def refuse(path, *args, **kwargs):
        if Path(path).name.startswith(".staging-"):
            kwargs["onexc"](os.rmdir, str(path), PermissionError(errno.EACCES, "Permission denied", str(path)))
        else:
            rmtree(path, *args, **kwargs)

    patch.setattr(shutil, "rmtree", refuse)


@pytest.mark.parametrize("state_lost", [False, True])
def test_gc_deletes_withdrawn_staged_results_or_fails(saved, monkeypatch, state_lost):
    """The withdrawal arrives during the download, and the staged database cannot be deleted at first."""
    root = saved.destination
    with monkeypatch.context() as patch:
        refuse_to_delete_staging(patch)
        at_recheck(patch, lambda: withdraw(saved))
        assert run_cli(saved, "sync", "--yes").returncode == 1
        [stage] = (root / GENERATIONS_DIR).glob(".staging-*")
        assert (stage / DB).is_file()
        if state_lost:
            store.state_path(root).unlink()
        failed = run_cli(saved, "local", "gc", str(root))
        assert failed.returncode == 1 and stage.name in failed.stderr and "removed_generations" not in failed.stdout
        assert (stage / DB).is_file()

    partial = root / ".genome-sync/download-killed"
    partial.mkdir()
    with store.sync_lock(root):  # The staged results of a running sync are not abandoned.
        busy = run_cli(saved, "local", "gc", str(root))
        assert busy.returncode == 1 and "already running" in busy.stderr and stage.is_dir()
    done = run_cli(saved, "local", "gc", str(root))
    assert done.returncode == 0 and json.loads(done.stdout) == {"removed_generations": [stage.name]}, done.stderr
    assert not stage.exists() and not partial.exists()


def tree(folder: Path) -> list[tuple[str, bytes | None]]:
    return sorted((str(p.relative_to(folder)), p.read_bytes() if p.is_file() else None) for p in folder.rglob("*"))


UNRELATED = (".staging-family-photos", ".damaged-archive", ".install-notes", ".staging-g1-photos",
             ".staging-g0-0123456789ab", ".staging-g1-0123456789ab-old", ".damaged-g1-0123456789ab",
             ".damaged-g1-0123456789ab-old", ".install-g1-0123456789ab-0")


def test_gc_leaves_a_folder_without_genome_sync_state_untouched(saved, tmp_path):
    """The prefixes alone once matched, before anything showed that the folder was ours."""
    folder = tmp_path / "pictures"
    for name in (*UNRELATED, ".staging-g1-0123456789ab"):
        (folder / GENERATIONS_DIR / name).mkdir(parents=True)
        (folder / GENERATIONS_DIR / name / "keep.jpg").write_bytes(b"photo")
    before = tree(folder)
    run = run_cli(saved, "local", "gc", str(folder))
    assert run.returncode == 0 and json.loads(run.stdout) == {"removed_generations": []}, run.stderr
    assert store.reclaim_generations(folder, partials=True) == []
    assert tree(folder) == before  # Not even a lock file was added.


def test_gc_deletes_only_complete_generated_names(saved):
    root = saved.destination
    assert run_cli(saved, "sync", "--yes").returncode == 0
    prefix = store.load_local_state(root)["active_prefix"]
    # Earlier clients made the first two, and a copy in them can be withdrawn by now.
    abandoned = [f"{kind}-g1-0123456789ab{end}" for kind, end in ((".damaged", "-4711"), (".install", "-4711"), (".staging", ""))]
    generations = root / GENERATIONS_DIR
    for name in (*UNRELATED, *abandoned):
        (generations / name).mkdir()
        (generations / name / "file").write_bytes(b"data")

    done = run_cli(saved, "local", "gc", str(root))
    assert done.returncode == 0, done.stderr
    assert json.loads(done.stdout) == {"removed_generations": abandoned}
    assert sorted(path.name for path in generations.iterdir()) == sorted((*UNRELATED, prefix))
    assert run_cli(saved, "sync", "--yes").returncode == 0  # The sweep of a sync spares them too.
    assert all((generations / name / "file").read_bytes() == b"data" for name in UNRELATED)


@pytest.mark.skipif(sys.platform == "win32" or os.geteuid() == 0, reason="needs POSIX folder permissions")
def test_a_read_only_donor_folder_does_not_keep_withdrawn_results(saved):
    """The guide cannot be written then. That once ended the call before it deleted the results."""
    root = saved.destination
    assert run_cli(saved, "sync", "--yes").returncode == 0
    folder = store.generation_dir(root, store.load_local_state(root)["active_prefix"])
    raw = withdraw(saved)
    root.chmod(0o555)
    try:
        with pytest.raises(PermissionError, match="Permission denied"):
            store.accept_control(root, raw, pubkeys=TEST_PUBKEYS)
        assert not folder.exists() and store.load_local_state(root)["status"] == "WITHDRAWN"
        assert run_cli(saved, "sync", "--yes").returncode == 1  # It stays loud.
    finally:
        root.chmod(0o700)
    assert run_cli(saved, "sync", "--yes").returncode == 0
    assert not (root / REPORT).exists() and "WITHDRAWN" in (root / GUIDE).read_text(encoding="utf-8")


def test_the_sweep_keeps_the_download_folder_of_this_sync_behind_a_symlink(saved, tmp_path):
    assert run_cli(saved, "sync", "--yes").returncode == 0
    link = tmp_path / "link"
    link.symlink_to(saved.destination)
    mine, old = (link / ".genome-sync" / name for name in ("download-mine", "download-old"))
    mine.mkdir()
    old.mkdir()
    store.reclaim_generations(link, partials=True, keep=mine)
    assert mine.is_dir() and not old.exists()


@pytest.mark.parametrize("only", ["all", "results", "lab"])
def test_every_section_records_a_withdrawal(saved, only):
    root = saved.destination
    assert run_cli(saved, "sync", "--yes").returncode == 0
    folder = store.generation_dir(root, store.load_local_state(root)["active_prefix"])
    stage = root / GENERATIONS_DIR / ".staging-g2-0123456789ab"
    stage.mkdir()
    withdraw(saved)
    assert run_cli(saved, "sync", "--yes", "--only", only).returncode == 0
    assert store.load_floor("tester")["highest_control_seq"] == 2
    assert store.load_local_state(root)["status"] == "WITHDRAWN"
    assert not folder.exists() and not stage.exists() and not (root / REPORT).exists()


# --- disk space


@pytest.mark.parametrize("prune", [False, True])
def test_replaced_reads_need_no_space_for_a_copy(saved, monkeypatch, prune):
    """The new reads are staged and verified. Only an index is left to download, and the old reads are moved."""
    root = saved.destination
    assert run_cli(saved, "sync", "--yes").returncode == 0
    live, new, index = root / "labs/sr_1/reads.cram", b"REPLACED-READS" * 50, b"INDEX-2"
    old = live.read_bytes()
    publish_generation(Path(saved.environment["FAKE_B2_ROOT"]), generation=2, labs={"labs/sr_1/reads.cram": ("sr_1", new, index)})
    storage.put(sync.staged_labs(root) / f"{hashlib.sha256(new).hexdigest()}.1", new)
    monkeypatch.setattr(sync, "free_bytes", lambda _: int(1.1 * len(index)))
    done = run_cli(saved, "sync", "--yes", "--only", "lab", *(["--prune"] if prune else []))
    assert done.returncode == 0 and "1 from an interrupted sync" in done.stdout, done.stderr
    assert live.read_bytes() == new
    kept = root / "_retained/labs/sr_1/reads.cram"
    assert not kept.exists() if prune else kept.read_bytes() == old


# --- the check just before activation


def at_recheck(monkeypatch, action) -> None:
    """Inject a failure or withdrawal at the final B2 version check."""
    check = FakeRemote.current_unchanged

    def spy(self):
        action()
        return check(self)

    monkeypatch.setattr(FakeRemote, "current_unchanged", spy)


def offline() -> None:
    raise Refused("B2 failed while reading CURRENT.json")


@pytest.mark.parametrize("only", ["all", "results", "lab"])
@pytest.mark.parametrize("event", ["withdrawal", "offline"])
def test_nothing_is_activated_without_a_fresh_check(saved, monkeypatch, only, event):
    """Everything is downloaded by then. A withdrawal or a failed check must still win."""
    root = saved.destination
    with monkeypatch.context() as patch:
        at_recheck(patch, offline if event == "offline" else lambda: withdraw(saved))
        run = run_cli(saved, "sync", "--yes", "--only", only)
    assert run.returncode == 1 and "Traceback" not in run.stderr
    assert ("could not confirm" if event == "offline" else "changed during the download") in run.stderr
    assert not (root / REPORT).exists() and not (root / "labs").exists()
    assert not (root / GENERATIONS_DIR).exists() or not list((root / GENERATIONS_DIR).iterdir())
    state = store.load_local_state(root)
    assert state["status"] == ("WAITING" if event == "offline" else "WITHDRAWN")
    assert state["active_generation"] is None and not state["owned_labs"]


@pytest.mark.parametrize("event", ["new release", "offline"])
def test_a_failed_check_keeps_the_installed_release(saved, monkeypatch, event):
    """A sync without changes has no staged results. It must not delete the installed ones instead."""
    root = saved.destination
    assert run_cli(saved, "sync", "--yes").returncode == 0
    remote = Path(saved.environment["FAKE_B2_ROOT"])
    with monkeypatch.context() as patch:
        at_recheck(patch, offline if event == "offline" else lambda: publish_generation(remote, generation=2))
        assert run_cli(saved, "sync", "--yes").returncode == 1
    assert run_cli(saved, "local", "verify", str(root)).returncode == 0
    assert store.load_local_state(root)["active_generation"] == 1


# --- interruptions


class Killed(BaseException):
    """Ends the process at once, as a power failure does."""


def test_a_crash_during_activation_never_pairs_a_report_with_another_release(saved, tmp_path, monkeypatch):
    """Both reports have the same size, so a size check cannot tell them apart."""
    root, state_home = saved.destination, Path(saved.environment["XDG_STATE_HOME"])
    reports = {1: "Report A: BRCA1 refused\n", 2: "Report B: BRCA1 present\n"}
    assert len(reports[1]) == len(reports[2])
    remote = Path(saved.environment["FAKE_B2_ROOT"])
    publish_generation(remote, generation=1, report_text=reports[1])
    assert run_cli(saved, "sync", "--yes").returncode == 0
    new = publish_generation(remote, generation=2, report_text=reports[2], compress_db=False)
    store.accept_control(root, new["raw_current"], pubkeys=TEST_PUBKEYS)
    before = tmp_path / "before"
    shutil.copytree(root, before / "root")
    shutil.copytree(state_home, before / "state")
    delivery = remote / "tester" / new["manifest_prefix"]

    def activate(crash_at: int) -> int:
        """Activate generation 2 and crash before step `crash_at`. Return the number of steps."""
        steps = 0

        def crashing(function):
            def step(*args, **kwargs):
                nonlocal steps
                steps += 1
                if steps == crash_at:
                    raise Killed
                return function(*args, **kwargs)
            return step

        stage = root / GENERATIONS_DIR / f".staging-{new['manifest_prefix']}"
        shutil.copytree(delivery, stage)
        with monkeypatch.context() as patch:
            for name in ("put", "remove", "_publish_root", "reclaim_generations"):
                patch.setattr(store, name, crashing(getattr(store, name)))
            store.activate_generation(root, new["raw_current"], new["raw_manifest"], stage, pubkeys=TEST_PUBKEYS)
        return steps

    def check() -> int:
        generation = store.load_local_state(root)["active_generation"]
        if (root / REPORT).exists():
            assert (root / REPORT).read_text() == reports[generation]
        # Opening the folder completes the interrupted step.
        assert run_cli(saved, "query", str(root), stdin="SELECT 1 AS ok").returncode == 0
        assert (root / REPORT).read_text() == reports[generation]
        assert f"g{generation}-" in (root / GUIDE).read_text(encoding="utf-8")
        assert run_cli(saved, "local", "verify", str(root)).returncode == 0
        return generation

    steps = activate(0)
    assert check() == 2 and steps >= 8
    seen = []
    for crash_at in range(1, steps + 1):
        for saved_copy, live in ((before / "root", root), (before / "state", state_home)):
            storage.remove_tree(live)
            shutil.copytree(saved_copy, live)
        with pytest.raises(Killed):
            activate(crash_at)
        seen.append(check())
    assert seen == sorted(seen) and set(seen) == {1, 2}, seen  # crashes on both sides of the commit


def test_a_query_never_brings_back_the_report_of_a_withdrawn_release(saved, monkeypatch):
    """The query checks the old floor. Then a withdrawal deletes the report and dies before it writes CURRENT.json."""
    root = saved.destination
    assert run_cli(saved, "sync", "--yes").returncode == 0
    raw = withdraw(saved)
    (root / REPORT).unlink()  # An interrupted activation leaves this, and the next query completes it.
    control_lock, put = store.control_lock, store.put

    def withdraw_first(folder):
        def killed(path, *args, **kwargs):
            if path == store.current_path(root):
                raise Killed
            put(path, *args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(store, "control_lock", control_lock)
            patch.setattr(store, "put", killed)
            with pytest.raises(Killed):
                store.accept_control(root, raw, pubkeys=TEST_PUBKEYS)
        return control_lock(folder)

    with monkeypatch.context() as patch:
        patch.setattr(store, "control_lock", withdraw_first)
        held = run_cli(saved, "query", str(root), stdin="SELECT 1")
    assert held.returncode == 3 and "anti-rollback floor" in held.stderr
    assert not (root / REPORT).exists()
    assert run_cli(saved, "query", str(root), stdin="SELECT 1").returncode == 3
    assert not (root / REPORT).exists()


@pytest.mark.parametrize("command", [("query",), ("sync", "--yes", "--only", "results")])
def test_another_folder_records_no_withdrawal_while_a_report_is_published(saved, tmp_path, monkeypatch, command):
    """Both folders share the floor. Between its last check and the report, the withdrawal has to wait."""
    root, other = saved.destination, tmp_path / "other"
    assert run_cli(saved, "sync", "--yes").returncode == 0
    if command[0] == "query":
        command = (*command, str(root))
    else:  # The activation repairs the results.
        storage.remove_tree(store.generation_dir(root, store.load_local_state(root)["active_prefix"]))
    (root / REPORT).unlink()
    publish, lock, withdrawals = store._publish_root, store.lock, []

    def withdraw_elsewhere(*args):
        withdrawals.append(withdraw(saved))
        with monkeypatch.context() as patch:
            patch.setattr(store, "lock", lambda path: lock(path, blocking=False, busy=f"{path.name} is busy"))
            with pytest.raises(Refused, match=f"{store.floor_path('tester').stem}.lock is busy"):
                store.accept_control(other, withdrawals[0], pubkeys=TEST_PUBKEYS)
        assert store.load_floor("tester")["highest_control_seq"] == 1
        publish(*args)

    with monkeypatch.context() as patch:
        patch.setattr(store, "_publish_root", withdraw_elsewhere)
        done = run_cli(saved, *command, stdin="SELECT 1")
    assert done.returncode == 0 and len(withdrawals) == 1, done.stderr
    store.accept_control(other, withdrawals[0], pubkeys=TEST_PUBKEYS)
    (root / REPORT).unlink()
    held = run_cli(saved, "query", str(root), stdin="SELECT 1")
    assert held.returncode == 3 and "anti-rollback floor" in held.stderr and not (root / REPORT).exists()


def test_a_changed_report_fails_verify_and_a_query_never_reads_it(saved, monkeypatch):
    root = saved.destination
    assert run_cli(saved, "sync", "--yes").returncode == 0
    report = root / REPORT
    report.write_bytes(report.read_bytes()[::-1])
    verify = run_cli(saved, "local", "verify", str(root))
    assert verify.returncode == 1 and "SHA-256 mismatch" in verify.stderr

    checks = []
    check_currency = store.check_currency
    monkeypatch.setattr(store, "check_currency", lambda *a, **k: checks.append(a) or check_currency(*a, **k))
    assert run_cli(saved, "query", str(root), stdin="SELECT 1").returncode == 0
    assert len(checks) == 1  # One currency check for each query while nothing changes.


# --- resuming the results


def test_an_interrupted_results_sync_downloads_only_the_rest(saved, monkeypatch, tmp_path):
    root, log = saved.destination, tmp_path / "downloads.log"
    failed = run_cli(saved, "sync", "--yes", "--jobs", "1", env={"FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "report_items.json"})
    assert failed.returncode == 1
    [stage] = (root / GENERATIONS_DIR).glob(".staging-*")
    assert (stage / DB).is_file() and (stage / REPORT).is_file() and not (stage / "report_items.json").exists()
    (stage / ".genome-temp-killed").write_bytes(b"half")  # A killed process cannot remove its temporary file.
    (stage / REPORT).write_bytes(b"damaged since")

    done = run_cli(saved, "sync", "--yes", env={"FAKE_B2_DOWNLOAD_LOG": str(log)})
    assert done.returncode == 0, done.stderr
    fetched = [name.rsplit("/", 1)[-1] for name in log.read_text().splitlines()]
    assert "genome.duckdb.zst" not in fetched and {REPORT, "report_items.json"} <= set(fetched)
    assert not stage.exists() and run_cli(saved, "local", "verify", str(root)).returncode == 0

    monkeypatch.setattr(FakeRemote, "sizes", lambda self: pytest.fail("listed B2 with nothing to download"))
    monkeypatch.setattr(FakeRemote, "_object", lambda self, name: self.root / self.donor / name)
    assert run_cli(saved, "sync", "--yes").returncode == 0


@pytest.mark.parametrize("event", ["withdrawal", "new release"])
def test_staged_results_of_another_or_withdrawn_release_are_never_resumed(saved, event):
    root = saved.destination
    assert run_cli(saved, "sync", "--yes", "--jobs", "1", env={"FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "report_items.json"}).returncode == 1
    [stage] = (root / GENERATIONS_DIR).glob(".staging-*")
    remote = Path(saved.environment["FAKE_B2_ROOT"])
    if event == "withdrawal":
        withdraw(saved)
    else:
        publish_generation(remote, generation=2)
    assert run_cli(saved, "sync", "--yes", "--only", "lab").returncode == 0  # No results are read in this run.
    assert not stage.exists()


# --- the files at the top of the folder


def test_evidence_and_survey_follow_the_release(saved):
    root, remote = saved.destination, Path(saved.environment["FAKE_B2_ROOT"])
    first = {"EVIDENCE.md": b"# Guide 1\n", "survey.md": b"# My answers\n"}
    publish_generation(remote, generation=1, extra_files=first)
    assert run_cli(saved, "sync", "--yes").returncode == 0
    assert {name: (root / name).read_bytes() for name in first} == first
    (root / "survey.md").write_bytes(b"# Damaged\n!!")
    assert run_cli(saved, "local", "verify", str(root)).returncode == 1
    assert run_cli(saved, "sync", "--yes").returncode == 0
    assert (root / "survey.md").read_bytes() == first["survey.md"]

    publish_generation(remote, generation=2, extra_files={"EVIDENCE.md": b"# Guide 2\n"})
    assert run_cli(saved, "sync", "--yes").returncode == 0
    assert (root / "EVIDENCE.md").read_bytes() == b"# Guide 2\n" and not (root / "survey.md").exists()

    publish_generation(remote, generation=3, extra_files=first)
    assert run_cli(saved, "sync", "--yes").returncode == 0
    assert (root / "survey.md").is_file()
    gen3 = store.load_local_state(root)["active_manifest_sha256"]
    publish_withdrawal(remote, control_seq=4, minimum_generation=4, withdrawn_generations=[withdrawn(3, gen3)])
    assert run_cli(saved, "sync", "--yes").returncode == 0
    assert not (root / "survey.md").exists() and not (root / REPORT).exists() and (root / "EVIDENCE.md").is_file()


def test_a_survey_that_the_donor_wrote_is_never_deleted(saved):
    root = saved.destination
    root.mkdir()
    (root / "survey.md").write_text("my own notes")
    assert run_cli(saved, "sync", "--yes").returncode == 0  # This release has no survey.
    withdraw(saved)
    assert run_cli(saved, "sync", "--yes").returncode == 0
    assert (root / "survey.md").read_text() == "my own notes"


def test_donor_survey_preserved_on_release_survey_and_lost_state_withdrawal_cleans_up(saved):
    """Opus+Astra review regressions: preserve donor-authored survey.md in _retained/ when a release ships
    a different survey, clean up delivered survey.md even if state.json was lost, and sweep .genome-temp-*."""
    root, remote = saved.destination, Path(saved.environment["FAKE_B2_ROOT"])
    root.mkdir()
    (root / "survey.md").write_text("donor personal answers")
    publish_generation(remote, generation=2, extra_files={"survey.md": b"# Shipped survey\n"})
    assert run_cli(saved, "sync", "--yes").returncode == 0
    assert (root / "survey.md").read_bytes() == b"# Shipped survey\n"
    assert (root / "_retained" / "survey.md").read_text() == "donor personal answers"

    # Simulate lost state.json + an abandoned root .genome-temp-* file before withdrawal.
    gen2 = store.load_local_state(root)["active_manifest_sha256"]
    store.state_path(root).unlink()
    (root / ".genome-temp-orphan").write_bytes(b"half written")
    publish_withdrawal(remote, control_seq=3, minimum_generation=3, withdrawn_generations=[withdrawn(2, gen2)])
    assert run_cli(saved, "sync", "--yes").returncode == 0
    assert not (root / "survey.md").exists()
    assert not (root / ".genome-temp-orphan").exists()
    assert (root / "_retained" / "survey.md").read_text() == "donor personal answers"


@pytest.mark.skipif(sys.platform == "win32" or os.geteuid() == 0, reason="needs POSIX file permissions")
@pytest.mark.parametrize("shipped_survey", [False, True])
def test_unreadable_survey_never_blocks_withdrawn_generation_deletion(saved, shipped_survey):
    """Astra XHigh BLOCK #1a: an unreadable unowned survey.md must never prevent deleting withdrawn genome.duckdb."""
    root, remote = saved.destination, Path(saved.environment["FAKE_B2_ROOT"])
    if shipped_survey:
        publish_generation(remote, generation=1, extra_files={"survey.md": b"# Shipped survey\n"})
    else:
        root.mkdir()
        (root / "survey.md").write_text("private unreadable notes")
    assert run_cli(saved, "sync", "--yes").returncode == 0
    gen1_state = store.load_local_state(root)
    folder = store.generation_dir(root, gen1_state["active_prefix"])
    assert (folder / DB).is_file()
    if shipped_survey:
        store.state_path(root).unlink()
        publish_withdrawal(remote, control_seq=2, minimum_generation=2, withdrawn_generations=[withdrawn(1, gen1_state["active_manifest_sha256"])])
    else:
        withdraw(saved)

    survey = root / "survey.md"
    survey.chmod(0o000)
    try:
        res = run_cli(saved, "sync", "--yes")
        if shipped_survey:
            assert res.returncode == 1 and "survey.md" in res.stderr
        else:
            assert res.returncode == 0, res.stderr
        assert not folder.exists() and not (root / REPORT).exists()
        assert store.load_local_state(root)["status"] == "WITHDRAWN"
    finally:
        survey.chmod(0o600)
    if shipped_survey:
        # Generation dir is already gone; once permissions are restored, gc still identifies and deletes survey.md.
        retry = run_cli(saved, "local", "gc", str(root))
        assert retry.returncode == 0, retry.stderr
        assert not survey.exists()
        assert "pending_survey_sha256" not in store.load_local_state(root)
    else:
        assert survey.read_text() == "private unreadable notes"


def test_failed_survey_unlink_with_lost_state_preserves_ownership_for_retry_gc(saved, monkeypatch):
    """Astra XHigh BLOCK #1b: if state.json was lost and survey.md unlink fails before generation deletion,
    reclaim_generations must persist owns_survey=True so the next gc still deletes survey.md."""
    root, remote = saved.destination, Path(saved.environment["FAKE_B2_ROOT"])
    publish_generation(remote, generation=1, extra_files={"survey.md": b"# Shipped survey\n"})
    assert run_cli(saved, "sync", "--yes").returncode == 0
    gen1_state = store.load_local_state(root)
    folder = store.generation_dir(root, gen1_state["active_prefix"])
    store.state_path(root).unlink()
    publish_withdrawal(remote, control_seq=2, minimum_generation=2, withdrawn_generations=[withdrawn(1, gen1_state["active_manifest_sha256"])])

    real_unlink = os.unlink

    def block_survey(path, *args, **kwargs):
        if Path(path) == root / "survey.md":
            raise PermissionError(errno.EACCES, "Permission denied", str(path))
        real_unlink(path, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(os, "unlink", block_survey)
        failed = run_cli(saved, "sync", "--yes")
        assert failed.returncode == 1 and "survey.md" in failed.stderr
        assert not folder.exists() and (root / "survey.md").is_file()
        assert store.load_local_state(root)["owns_survey"] is True

    # Generation dir is already gone; the next gc must still remove the delivered survey.md.
    retry = run_cli(saved, "local", "gc", str(root))
    assert retry.returncode == 0, retry.stderr
    assert not (root / "survey.md").exists()
    assert store.load_local_state(root)["owns_survey"] is False


@pytest.mark.skipif(sys.platform == "win32" or os.geteuid() == 0, reason="needs POSIX file permissions")
@pytest.mark.parametrize("obstacle", ["unreadable", "undeletable"])
def test_a_crash_after_the_generation_is_deleted_keeps_the_claim_on_its_survey(saved, monkeypatch, obstacle):
    """Without state.json, only the deleted generation could show that survey.md was delivered with it."""
    root, survey = saved.destination, saved.destination / "survey.md"
    remote = Path(saved.environment["FAKE_B2_ROOT"])
    publish_generation(remote, generation=1, extra_files={"survey.md": b"# Shipped survey\n"})
    assert run_cli(saved, "sync", "--yes").returncode == 0
    state = store.load_local_state(root)
    folder = store.generation_dir(root, state["active_prefix"])
    store.state_path(root).unlink()
    raw = publish_withdrawal(remote, control_seq=2, minimum_generation=2,
                             withdrawn_generations=[withdrawn(1, state["active_manifest_sha256"])])
    unlink, remove_tree = os.unlink, store.remove_tree

    def block_survey(path, *args, **kwargs):
        if Path(path) == survey:
            raise PermissionError(errno.EACCES, "Permission denied", str(path))
        unlink(path, *args, **kwargs)

    def delete_and_die(path):
        remove_tree(path)
        raise Killed

    with monkeypatch.context() as patch:
        if obstacle == "unreadable":
            survey.chmod(0o000)
        else:
            patch.setattr(os, "unlink", block_survey)
        with monkeypatch.context() as crash, pytest.raises(Killed):
            crash.setattr(store, "remove_tree", delete_and_die)
            store.accept_control(root, raw, pubkeys=TEST_PUBKEYS)
        assert not folder.exists() and survey.exists()
        failed = run_cli(saved, "local", "gc", str(root))
        assert failed.returncode == 1 and "survey.md" in failed.stderr, failed.stdout
    survey.chmod(0o600)
    done = run_cli(saved, "local", "gc", str(root))
    assert done.returncode == 0 and not survey.exists(), done.stderr


def test_a_full_disk_never_keeps_a_withdrawn_generation_for_the_sake_of_its_survey(saved, monkeypatch):
    """The claim on survey.md is written before the deletion. If that fails, the deletion goes on and frees space."""
    root, survey = saved.destination, saved.destination / "survey.md"
    remote = Path(saved.environment["FAKE_B2_ROOT"])
    publish_generation(remote, generation=1, extra_files={"survey.md": b"# Shipped survey\n"})
    assert run_cli(saved, "sync", "--yes").returncode == 0
    state = store.load_local_state(root)
    folder = store.generation_dir(root, state["active_prefix"])
    store.state_path(root).unlink()
    raw = publish_withdrawal(remote, control_seq=2, minimum_generation=2,
                             withdrawn_generations=[withdrawn(1, state["active_manifest_sha256"])])
    remove, save = store.remove, store._save_state

    def keep_survey(path, **kwargs):
        if path == survey:
            raise PermissionError(errno.EACCES, "Permission denied", str(path))
        remove(path, **kwargs)

    def full(folder_, state):
        if state["owns_survey"] and (folder / DB).exists():
            raise OSError(errno.ENOSPC, "No space left on device")
        save(folder_, state)

    with monkeypatch.context() as patch:
        patch.setattr(store, "remove", keep_survey)
        patch.setattr(store, "_save_state", full)
        with pytest.raises(store.CleanupFailed, match="survey.md"):
            store.accept_control(root, raw, pubkeys=TEST_PUBKEYS)
    assert not folder.exists() and store.load_local_state(root)["owns_survey"] is True
    assert run_cli(saved, "local", "gc", str(root)).returncode == 0 and not survey.exists()


@pytest.mark.parametrize("killed", [False, True])
def test_a_survey_claim_that_cannot_be_saved_leaves_its_proof(saved, monkeypatch, killed):
    """No write of the claim succeeds. The results go, and the copy in the release still shows whose survey.md it is."""
    root, survey = saved.destination, saved.destination / "survey.md"
    remote = Path(saved.environment["FAKE_B2_ROOT"])
    publish_generation(remote, generation=1, extra_files={"survey.md": b"# Shipped survey\n"})
    assert run_cli(saved, "sync", "--yes").returncode == 0
    state = store.load_local_state(root)
    folder = store.generation_dir(root, state["active_prefix"])
    store.state_path(root).unlink()
    raw = publish_withdrawal(remote, control_seq=2, minimum_generation=2,
                             withdrawn_generations=[withdrawn(1, state["active_manifest_sha256"])])
    remove, save, claims = store.remove, store._save_state, []

    def keep_survey(path, **kwargs):
        if path == survey:
            raise PermissionError(errno.EACCES, "Permission denied", str(path))
        remove(path, **kwargs)

    def full(folder_, state):
        if state["owns_survey"]:
            claims.append(state)
            if killed and len(claims) == 2:
                raise Killed
            raise OSError(errno.ENOSPC, "No space left on device")
        save(folder_, state)

    with monkeypatch.context() as patch:
        patch.setattr(store, "remove", keep_survey)
        patch.setattr(store, "_save_state", full)
        with pytest.raises(Killed if killed else store.CleanupFailed):
            store.accept_control(root, raw, pubkeys=TEST_PUBKEYS)
        assert len(claims) == 2 and [path.name for path in folder.iterdir()] == ["survey.md"]
        killed = False
        failed = run_cli(saved, "local", "gc", str(root))
        assert failed.returncode == 1 and "survey.md" in failed.stderr and survey.exists(), failed.stdout
    done = run_cli(saved, "local", "gc", str(root))
    assert done.returncode == 0 and not survey.exists() and not folder.exists(), done.stderr


def test_gc_without_state_never_passes_over_installed_results(saved, monkeypatch):
    """A withdrawal that cannot write state.json leaves everything in place, and gc cannot tell what it is."""
    root = saved.destination
    publish_generation(Path(saved.environment["FAKE_B2_ROOT"]), generation=1, extra_files={"survey.md": b"# Shipped\n"})
    assert run_cli(saved, "sync", "--yes").returncode == 0
    state = store.load_local_state(root)
    folder = store.generation_dir(root, state["active_prefix"])
    store.state_path(root).unlink()
    publish_withdrawal(Path(saved.environment["FAKE_B2_ROOT"]), control_seq=2, minimum_generation=2,
                       withdrawn_generations=[withdrawn(1, state["active_manifest_sha256"])])

    def full(*_args):
        raise OSError(errno.ENOSPC, "No space left on device")

    with monkeypatch.context() as patch:
        patch.setattr(store, "_save_state", full)
        assert run_cli(saved, "sync", "--yes").returncode == 1
    failed = run_cli(saved, "local", "gc", str(root))
    assert failed.returncode == 1 and folder.name in failed.stderr and not failed.stdout
    assert run_cli(saved, "sync", "--yes").returncode == 0
    assert not folder.exists() and not (root / "survey.md").exists()
    assert run_cli(saved, "local", "gc", str(root)).returncode == 0


@pytest.mark.parametrize("shipped_survey", [True, False], ids=["shipped_survey", "donor_authored_survey"])
def test_unreadable_generation_survey_with_lost_state_keeps_generation_until_settled(saved, shipped_survey):
    """Astra 04:20 BLOCK #2: when state.json was lost and generations/<prefix>/survey.md is transiently
    unreadable, GC must not delete the generation before proving whether root survey.md was delivered."""
    root, remote = saved.destination, Path(saved.environment["FAKE_B2_ROOT"])
    publish_generation(remote, generation=1, extra_files={"survey.md": b"# Shipped survey\n"})
    assert run_cli(saved, "sync", "--yes").returncode == 0
    gen1_state = store.load_local_state(root)
    folder = store.generation_dir(root, gen1_state["active_prefix"])
    if not shipped_survey:
        (root / "survey.md").write_text("donor edited notes", encoding="utf-8")
    store.state_path(root).unlink()
    publish_withdrawal(remote, control_seq=2, minimum_generation=2, withdrawn_generations=[withdrawn(1, gen1_state["active_manifest_sha256"])])

    gen_survey = folder / "survey.md"
    gen_survey.chmod(0o000)
    try:
        failed = run_cli(saved, "sync", "--yes")
        assert failed.returncode == 1 and "survey.md" in failed.stderr
        assert folder.is_dir() and (root / "survey.md").is_file()
        assert [p.name for p in folder.iterdir()] == ["survey.md"]
        assert not (folder / "genome.duckdb").exists()
        assert not (root / REPORT).exists()
        assert store.load_local_state(root)["status"] == "WITHDRAWN"
    finally:
        gen_survey.chmod(0o600)

    retry = run_cli(saved, "local", "gc", str(root))
    assert retry.returncode == 0, retry.stderr
    assert not folder.exists()
    if shipped_survey:
        assert not (root / "survey.md").exists()
    else:
        assert (root / "survey.md").read_text(encoding="utf-8") == "donor edited notes"


def test_an_interrupt_while_downloads_are_queued_is_seen(monkeypatch):
    """The first download may block before the last one is queued. Its thread must still be noticed."""
    release = threading.Event()
    monkeypatch.setattr(sync, "_fetch", lambda *_: release.wait(30))

    class Plan:
        def transfer_bytes(self):
            return 1

        @property
        def downloads(self):
            yield SimpleNamespace(rel="first"), Path("first")
            raise KeyboardInterrupt

    try:
        with pytest.raises(KeyboardInterrupt):
            sync._download(None, Plan(), Path("."), 2)
        assert sync.downloads_running()
    finally:
        release.set()
    assert not sync.downloads_running(grace=30)

STUCK = """
import sys, time
sys.path.insert(0, {tests!r})
from conftest import FakeRemote
from genome_sync import cli, sync
class Stuck(FakeRemote):
    def fetch(self, name, path, progress):
        if name.endswith("genome.duckdb.zst"):
            print("STUCK", flush=True)
            time.sleep(60)
        super().fetch(name, path, progress)
sync.Remote = Stuck
cli.main(["sync", "--yes"])
"""


@pytest.mark.parametrize("sig, code", [(signal.SIGINT, 130), (signal.SIGTERM, 143)])
def test_a_signal_stops_a_blocked_download_at_once(saved, sig, code):
    """Python cannot interrupt B2 threads. The command must exit anyway, unlocked and clean."""
    script = STUCK.format(tests=str(Path(__file__).parent))
    process = subprocess.Popen([sys.executable, "-c", script], env=saved.environment, text=True,
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        assert process.stdout is not None
        assert any(line == "STUCK\n" for line in process.stdout)
        started = time.monotonic()
        os.kill(process.pid, sig)
        _, err = process.communicate(timeout=20)
    finally:
        process.kill()
    assert process.returncode == code and time.monotonic() - started < 15
    assert "stopped" in err and "Traceback" not in err
    # A blocked thread can leave one partial file behind. The next sync removes it.
    assert run_cli(saved, "sync", "--yes").returncode == 0
    assert not list((saved.destination / ".genome-sync").glob("download-*"))


@pytest.mark.parametrize("event", ["routine", "corrupt", "withdrawal"])
def test_verified_cas_upgrade(saved, tmp_path, monkeypatch, event):
    root, remote = saved.destination, Path(saved.environment["FAKE_B2_ROOT"])
    name = "sources/documents/abc/positions.f32"
    sources = {name: b"p" * (4 << 20), "sources/papers/a.pdf": b"paper"}
    first = publish_generation(remote, extra_files=sources, cas=True)
    assert run_cli(saved, "sync", "--yes").returncode == 0
    old = root / GENERATIONS_DIR / first["manifest_prefix"]
    inode = (old / name).stat().st_ino
    removed = []
    if event == "withdrawal":
        removed = [withdrawn(1, first["manifest_sha256"])]
        monkeypatch.setattr(storage, "cow_clone", lambda *a, **k: pytest.fail("cloned withdrawn data"))
    elif event == "corrupt":
        (old / name).chmod(0o600)
        (old / name).write_bytes(b"x" * len(sources[name]))
    elif storage.supports_cow(old.parent):
        monkeypatch.setattr(sync, "free_bytes", lambda _: 1 << 20)
    second = publish_generation(remote, generation=2, extra_files=sources, cas=True, withdrawn_generations=removed)
    if removed:
        failed = run_cli(saved, "sync", "--yes", env={"FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "manifest.json"})
        assert failed.returncode == 1 and not old.exists()
        assert store.load_local_state(root)["status"] == "WITHDRAWN"
    log = tmp_path / "download.log"
    done = run_cli(saved, "sync", "--yes", env={"FAKE_B2_DOWNLOAD_LOG": str(log)})
    assert done.returncode == 0, done.stderr
    received = {key for key in log.read_text().splitlines() if key.startswith("sources/cas/")}
    expected = sources if removed else {name: sources[name]} if event == "corrupt" else {}
    assert received == {"sources/cas/" + storage.sha(data) for data in expected.values()}
    new = root / GENERATIONS_DIR / second["manifest_prefix"]
    assert not old.exists() and not list(root.rglob("cas"))
    assert all((new / rel).read_bytes() == data for rel, data in sources.items())
    if event == "routine" and sys.platform == "darwin" and storage.supports_cow(new.parent):
        assert (new / name).stat().st_ino != inode
    assert run_cli(saved, "local", "verify", str(root)).returncode == 0


def test_clone_fallback_rejects_wrong_bytes(tmp_path, monkeypatch):
    src, dst = tmp_path / "src", tmp_path / "dst"
    src.write_bytes(b"data")
    src.chmod(0o444)
    def unsupported(*_):
        raise OSError(errno.ENOTSUP, "not supported")

    monkeypatch.setattr(storage, "_clone", unsupported)
    with pytest.raises(Refused, match="SHA-256"):
        storage.cow_clone(src, dst, storage.sha(b"oops"), 4, allow_hardlink=True)
    assert list(tmp_path.iterdir()) == [src]
    assert storage.cow_clone(src, dst, storage.sha(b"data"), 4) == "copy"
    assert not src.samefile(dst)
    if os.name == "posix":
        assert storage.cow_clone(src, dst, storage.sha(b"data"), 4, allow_hardlink=True) == "hardlink"
        assert src.samefile(dst)


def test_interactive_results_reuses_plan(saved, tmp_path, monkeypatch):
    log = tmp_path / "download.log"
    for name, value in saved.environment.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("FAKE_B2_DOWNLOAD_LOG", str(log))
    monkeypatch.setattr(sync, "Remote", FakeRemote)
    monkeypatch.setattr(sync, "interactive", lambda: True)
    monkeypatch.setattr(sync, "_ask", lambda _: "r")
    options = sync.Options("tester", saved.destination, choose=True)
    assert sync.run(options, "id", "key") == ("ACTIVE", "results")
    fetched = log.read_text().splitlines()
    assert fetched.count("CURRENT.json") == 1
    assert sum(name.endswith("manifest.json") for name in fetched) == 1
    assert not any(name.startswith("labs/") for name in fetched)


@pytest.mark.parametrize("stage_timing", ["during_confirm", "during_confirm_with_resumed_stage", "during_download"])
def test_cross_folder_withdrawal_never_leaves_withdrawn_db_in_staging(saved, tmp_path, monkeypatch, stage_timing):
    """Astra R1 #1: a withdrawal recorded in another folder during confirmation or download (followed by a failed
    download) must never clone or leave a withdrawn database in `.staging-*`."""
    root, remote = saved.destination, Path(saved.environment["FAKE_B2_ROOT"])
    other = tmp_path / "other-destination"
    first = publish_generation(remote, generation=1)
    assert run_cli(saved, "sync", "--yes").returncode == 0
    assert store.load_local_state(root)["active_generation"] == 1

    # Gen 2 reuses the exact same genome.duckdb bytes as Gen 1, with an updated report.
    publish_generation(remote, generation=2, report_text="Donor Report Gen 2\n")
    if stage_timing == "during_confirm_with_resumed_stage":
        # Interrupted prior attempt leaves genome.duckdb already staged before the withdrawal arrives.
        interrupted = run_cli(
            saved, "sync", "--yes", "--only", "results", env={"FAKE_B2_FAIL_DOWNLOAD_SUFFIX": REPORT}
        )
        assert interrupted.returncode == 1
        assert list((root / GENERATIONS_DIR).glob(f".staging-*/{DB}"))

    def record_other_folder_withdrawal() -> None:
        raw_wd = publish_withdrawal(
            remote,
            control_seq=3,
            minimum_generation=2,
            withdrawn_generations=[withdrawn(1, first["manifest_sha256"])],
        )
        store.accept_control(other, raw_wd, pubkeys=TEST_PUBKEYS)

    clones: list[Path] = []
    real_cow_clone = storage.cow_clone

    def spy_cow_clone(src, *args, **kwargs):
        clones.append(src)
        return real_cow_clone(src, *args, **kwargs)

    for name, value in saved.environment.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("FAKE_B2_FAIL_DOWNLOAD_SUFFIX", REPORT)
    monkeypatch.setattr(sync, "Remote", FakeRemote)
    monkeypatch.setattr(storage, "cow_clone", spy_cow_clone)

    if stage_timing in ("during_confirm", "during_confirm_with_resumed_stage"):
        monkeypatch.setattr(sync, "interactive", lambda: True)

        def confirm_after_withdrawal(_question: str) -> str:
            record_other_folder_withdrawal()
            return "y"

        monkeypatch.setattr(sync, "_ask", confirm_after_withdrawal)
        options = sync.Options("tester", root, only="results", yes=False)
    else:
        real_download = sync._download

        def download_after_withdrawal(remote_obj, plan, work, jobs):
            record_other_folder_withdrawal()
            return real_download(remote_obj, plan, work, jobs)

        monkeypatch.setattr(sync, "_download", download_after_withdrawal)
        options = sync.Options("tester", root, only="results", yes=True)

    with pytest.raises(Refused):
        sync.run(options, "id", "key")

    if stage_timing == "during_confirm":
        assert clones == [], "must refuse before cloning any file after cross-folder withdrawal"
    assert not list((root / GENERATIONS_DIR).glob(".staging-*")), "no staging folder may remain after withdrawal"
    assert not list((root / GENERATIONS_DIR).glob(f".staging-*/{DB}")), "no withdrawn DB may remain in staging"


@pytest.mark.parametrize("when", ["cancel_after_withdrawal", "after_recheck", "mid_activate"])
def test_r2_withdrawal_on_cancel_and_before_activation_leaves_no_db(saved, tmp_path, monkeypatch, when):
    """Astra R2 #1: cancelling after a cross-folder withdrawal cleans `.staging-*`, and a withdrawal right
    after `_recheck` or mid-`activate_generation` never installs or leaves the withdrawn DB on disk."""
    root, remote = saved.destination, Path(saved.environment["FAKE_B2_ROOT"])
    other = tmp_path / "other-destination"
    first = publish_generation(remote, generation=1)
    assert run_cli(saved, "sync", "--yes").returncode == 0
    second = publish_generation(remote, generation=2, report_text="Donor Report Gen 2\n")
    gen2_dir = root / GENERATIONS_DIR / second["manifest_prefix"]

    def withdraw_elsewhere() -> None:
        raw_wd = publish_withdrawal(
            remote,
            control_seq=3,
            minimum_generation=3,
            withdrawn_generations=[withdrawn(1, first["manifest_sha256"]), withdrawn(2, second["manifest_sha256"])],
        )
        store.accept_control(other, raw_wd, pubkeys=TEST_PUBKEYS)

    for name, value in saved.environment.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(sync, "Remote", FakeRemote)

    if when == "cancel_after_withdrawal":
        # Interrupted prior attempt leaves the 1.5 MB DB in .staging-g2-*.
        assert run_cli(saved, "sync", "--yes", "--only", "results", env={"FAKE_B2_FAIL_DOWNLOAD_SUFFIX": REPORT}).returncode == 1
        assert list((root / GENERATIONS_DIR).glob(f".staging-*/{DB}"))
        monkeypatch.setattr(sync, "interactive", lambda: True)
        monkeypatch.setattr(sync, "_ask", lambda _: (withdraw_elsewhere(), "n")[1])
        assert sync.run(sync.Options("tester", root, only="results", yes=False), "id", "key") == ("CANCELLED", "results")
    elif when == "after_recheck":
        real_recheck = sync._recheck

        def withdraw_after_recheck(*args, **kwargs):
            real_recheck(*args, **kwargs)
            withdraw_elsewhere()

        monkeypatch.setattr(sync, "_recheck", withdraw_after_recheck)
        with pytest.raises(Refused, match="anti-rollback floor"):
            sync.run(sync.Options("tester", root, only="results", yes=True), "id", "key")
    else:
        # Withdrawal happens after initial check_transition, right before floor_lock / os.replace.
        real_verify_db = store.wire.verify_signed_database

        def withdraw_during_db_verify(*args, **kwargs):
            result = real_verify_db(*args, **kwargs)
            withdraw_elsewhere()
            return result

        monkeypatch.setattr(store.wire, "verify_signed_database", withdraw_during_db_verify)
        with pytest.raises(Refused, match="anti-rollback floor"):
            sync.run(sync.Options("tester", root, only="results", yes=True), "id", "key")

    assert not gen2_dir.exists(), "withdrawn generation must never be renamed into generations/"
    assert not list((root / GENERATIONS_DIR).glob(".staging-*")), "no staging folder may remain after withdrawal"
    assert not list((root / GENERATIONS_DIR).glob(f".staging-*/{DB}")), "no withdrawn DB may remain in staging"


@pytest.mark.skipif(os.name == "nt", reason="needs POSIX symlinks")
@pytest.mark.parametrize("target_kind", ["staging_dir", "generations_dir"])
def test_symlinked_staging_root_refuses_without_unlinking_outside_files(saved, tmp_path, target_kind):
    """Astra R2 #2: planning must refuse a symlinked `.staging-*` or `generations/` before traversing or unlinking."""
    root, remote = saved.destination, Path(saved.environment["FAKE_B2_ROOT"])
    first = publish_generation(remote, generation=1)
    outside = tmp_path / "outside-target"
    outside.mkdir()
    victim_file = outside / "precious.txt"
    victim_file.write_text("do not delete")
    victim_link = outside / REPORT
    victim_link.symlink_to(victim_file)
    victim_partial = outside / ".staging-g9-0123456789ab"
    victim_partial.mkdir()
    (victim_partial / "keep.txt").write_text("keep")

    generations = root / GENERATIONS_DIR
    if target_kind == "staging_dir":
        generations.mkdir(parents=True)
        (generations / f".staging-{first['manifest_prefix']}").symlink_to(outside)
    else:
        root.mkdir(parents=True)
        generations.symlink_to(outside)

    failed = run_cli(saved, "sync", "--yes", "--only", "results")
    assert failed.returncode == 1 and "symlink" in failed.stderr, failed.stdout + failed.stderr
    assert victim_file.read_text() == "do not delete"
    assert victim_link.is_symlink() and victim_link.readlink() == victim_file
    assert (victim_partial / "keep.txt").read_text() == "keep"


@pytest.mark.skipif(os.name == "nt", reason="needs POSIX symlinks and modes")
def test_symlink_in_active_generation_is_redownloaded_not_cloned(saved, tmp_path):
    """Astra R1 #2 + Opus #1: APFS CLONE_NOFOLLOW must never clone a symlink into the next generation or chmod outside."""
    root, remote = saved.destination, Path(saved.environment["FAKE_B2_ROOT"])
    pos_rel, paper_rel = "sources/documents/abc/positions.f32", "sources/papers/a.pdf"
    sources = {pos_rel: b"p" * (64 << 10), paper_rel: b"paper-bytes"}
    first = publish_generation(remote, generation=1, extra_files=sources, cas=True)
    assert run_cli(saved, "sync", "--yes").returncode == 0

    old = root / GENERATIONS_DIR / first["manifest_prefix"]
    outside = tmp_path / "outside.bin"
    outside.write_bytes(sources[pos_rel])
    outside.chmod(0o600)

    # Plant both an outside symlink and an intra-generation symlink in the old generation.
    for path in (old, old / "sources", old / "sources/documents", old / "sources/documents/abc", old / "sources/papers"):
        path.chmod(0o700)
    (old / pos_rel).unlink()
    (old / pos_rel).symlink_to(outside)
    sibling = old / "sources/papers/real.pdf"
    (old / paper_rel).rename(sibling)
    (old / paper_rel).symlink_to("real.pdf")

    second = publish_generation(remote, generation=2, extra_files=sources, cas=True)
    log = tmp_path / "download.log"
    done = run_cli(saved, "sync", "--yes", env={"FAKE_B2_DOWNLOAD_LOG": str(log)})
    assert done.returncode == 0, done.stderr

    fetched = set(log.read_text().splitlines())
    for data in sources.values():
        assert f"sources/cas/{storage.sha(data)}" in fetched, "symlinked source must be re-downloaded, not cloned"

    new = root / GENERATIONS_DIR / second["manifest_prefix"]
    for rel, data in sources.items():
        installed = new / rel
        assert not installed.is_symlink() and stat.S_ISREG(os.lstat(installed).st_mode)
        assert installed.read_bytes() == data
    assert outside.stat().st_mode & 0o777 == 0o600, "activation must never chmod outside symlink targets"
    assert run_cli(saved, "local", "verify", str(root)).returncode == 0


@pytest.mark.skipif(os.name == "nt", reason="needs POSIX symlinks and modes")
def test_cow_clone_and_activate_reject_symlinks(tmp_path, monkeypatch):
    """Astra R1 #2 unit control: cow_clone rejects symlink sources and symlink clone outputs; activate refuses symlinks."""
    outside = tmp_path / "outside.bin"
    payload = b"verified-bytes"
    outside.write_bytes(payload)
    outside.chmod(0o600)

    link = tmp_path / "src-link"
    link.symlink_to(outside)
    dst = tmp_path / "out" / "target"
    with pytest.raises(Refused, match="non-regular"):
        storage.cow_clone(link, dst, storage.sha(payload), len(payload))
    assert not storage.exists(dst) and outside.stat().st_mode & 0o777 == 0o600

    # Simulate a TOCTOU race where _clone produces a symlink at tmp (as APFS CLONE_NOFOLLOW does).
    regular = tmp_path / "regular"
    regular.write_bytes(payload)

    def clone_to_symlink(_src: Path, tmp: Path) -> str:
        tmp.symlink_to(outside)
        return "clonefile"

    monkeypatch.setattr(storage, "_clone", clone_to_symlink)
    with pytest.raises(Refused, match="non-regular"):
        storage.cow_clone(regular, dst, storage.sha(payload), len(payload))
    assert not storage.exists(dst) and list(dst.parent.iterdir()) == []
    assert outside.exists() and outside.stat().st_mode & 0o777 == 0o600

    # Defense in depth: activate_generation also rejects any symlink planted inside staging.
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state"))
    pub = publish_generation(tmp_path / "remote", generation=1, extra_files={"sources/doc.txt": payload}, compress_db=False)
    staged = tmp_path / "staged"
    shutil.copytree(pub["folder"], staged)
    (staged / "sources/doc.txt").unlink()
    (staged / "sources/doc.txt").symlink_to(outside)
    with pytest.raises(Refused, match="symlink"):
        store.activate_generation(tmp_path / "dest", pub["raw_current"], pub["raw_manifest"], staged, pubkeys=TEST_PUBKEYS)
    assert outside.stat().st_mode & 0o777 == 0o600


def test_copy_fallback_refuses_when_disk_space_is_insufficient(saved, tmp_path, monkeypatch):
    """Astra R1 #3: when supports_cow probes True but a per-file clone falls back to copy, refuse before writing."""
    root, remote = saved.destination, Path(saved.environment["FAKE_B2_ROOT"])
    publish_generation(remote, generation=1)
    assert run_cli(saved, "sync", "--yes").returncode == 0
    old = store.generation_dir(root, store.load_local_state(root)["active_prefix"])
    db_size = (old / DB).stat().st_size
    assert db_size > 100_000

    publish_generation(remote, generation=2, report_text="Donor Report Gen 2\n")

    # Let the filesystem probe report CoW support, but fail cloning specifically on genome.duckdb.
    real_clone = storage._clone
    if not storage.supports_cow(root / GENERATIONS_DIR):
        monkeypatch.setattr(storage, "supports_cow", lambda _: True)

    def fail_db_clone(src: Path, dst: Path) -> str:
        if src.name == DB:
            raise OSError(errno.ENOTSUP, "clone unsupported for this file")
        return real_clone(src, dst)

    monkeypatch.setattr(storage, "_clone", fail_db_clone)
    monkeypatch.setattr(sync, "free_bytes", lambda _: 4096)

    failed = run_cli(saved, "sync", "--yes", "--only", "results")
    assert failed.returncode == 1 and "Not enough free disk space" in failed.stderr, failed.stdout + failed.stderr
    assert "Traceback" not in failed.stderr
    assert not list((root / GENERATIONS_DIR).glob(f".staging-*/{DB}")), "DB must not be copied past free-space check"
    assert store.load_local_state(root)["active_generation"] == 1
    assert run_cli(saved, "local", "verify", str(root)).returncode == 0

    # Direct unit control on storage.cow_clone copy fallback.
    src, dst = tmp_path / "big.db", tmp_path / "stage" / "big.db"
    blob = b"D" * (32 << 10)
    src.write_bytes(blob)
    monkeypatch.setattr(storage, "_clone", lambda *_: (_ for _ in ()).throw(OSError(errno.ENOTSUP, "no clone")))
    monkeypatch.setattr(storage, "free_bytes", lambda _: 4096)
    with pytest.raises(Refused, match="Not enough free disk space"):
        storage.cow_clone(src, dst, storage.sha(blob), len(blob))
    assert not storage.exists(dst) and list(dst.parent.iterdir()) == []
