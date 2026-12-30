"""Supported systems, the offline doctor and native Windows.

The `windows` fixture imitates the Windows rules that differ from POSIX. On Windows it changes
nothing, so the same tests run there against the real system.
"""

from __future__ import annotations

import errno
import os
import signal
import stat
import subprocess
import sys
import threading
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest
from conftest import publish_generation, publish_withdrawal, run_cli

from genome_sync import cli, config, storage, store, wire
from genome_sync.storage import DB, REPORT, Refused

REAL_WINDOWS = os.name == "nt"
posix = pytest.mark.skipif(REAL_WINDOWS, reason="POSIX only")


def _windows_error(winerror: int, path) -> PermissionError:
    exc = PermissionError(errno.EACCES, "refused by Windows", str(path))
    exc.winerror = winerror
    return exc


@pytest.fixture
def windows(monkeypatch):
    """Windows rules for locks, read-only files, open files and syncing. Yields `hold(path)`."""
    if REAL_WINDOWS:
        yield lambda path: path.open("rb")
        return

    import fcntl

    held: set[int] = set()
    owners: dict[tuple[int, int], int] = {}
    unlink, replace, fsync = os.unlink, os.replace, os.fsync

    def locking(fd: int, mode: int, _count: int) -> None:
        info = os.fstat(fd)
        key = (info.st_dev, info.st_ino)
        if mode == 0:
            assert owners.pop(key) == fd
        elif owners.setdefault(key, fd) != fd:
            raise PermissionError(errno.EACCES, "Permission denied")

    def refuse(path, dir_fd=None) -> None:
        try:
            info = os.stat(path, dir_fd=dir_fd, follow_symlinks=False)
        except FileNotFoundError:
            return
        if info.st_ino in held:
            raise _windows_error(32, path)
        if stat.S_ISREG(info.st_mode) and not info.st_mode & stat.S_IWUSR:
            raise _windows_error(5, path)

    def windows_unlink(path, *, dir_fd=None) -> None:
        refuse(path, dir_fd)
        unlink(path, dir_fd=dir_fd)

    def windows_replace(source, target) -> None:
        refuse(target)
        replace(source, target)

    def windows_fsync(fd: int) -> None:
        if fcntl.fcntl(fd, fcntl.F_GETFL) & os.O_ACCMODE == os.O_RDONLY:  # folders are never writable
            raise OSError(errno.EBADF, "Bad file descriptor")
        fsync(fd)

    @contextmanager
    def hold(path: Path):
        inode = path.stat().st_ino
        held.add(inode)
        try:
            yield
        finally:
            held.discard(inode)

    monkeypatch.setattr(storage, "WINDOWS", True)
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.setitem(sys.modules, "fcntl", None)
    monkeypatch.setitem(sys.modules, "msvcrt", SimpleNamespace(LK_UNLCK=0, LK_NBLCK=2, locking=locking))
    monkeypatch.setattr(os, "unlink", windows_unlink)
    monkeypatch.setattr(os, "replace", windows_replace)
    monkeypatch.setattr(os, "fsync", windows_fsync)
    monkeypatch.delattr(os, "fchmod")
    yield hold


@posix
def test_the_package_loads_without_posix_modules():
    """Importing fcntl or naming SIGHUP at import time would stop every command on Windows."""
    script = """
import signal, sys
sys.modules["fcntl"] = None
del signal.SIGHUP
signal.SIGBREAK = signal.SIGUSR1
from genome_sync import cli, invites, query, summary, sync, transaction
print(*transaction._TERMINATION_SIGNALS)
"""
    run = subprocess.run([sys.executable, "-c", script], text=True, capture_output=True, check=False)
    assert run.returncode == 0, run.stderr
    assert run.stdout.split() == [str(int(signal.SIGTERM)), str(int(signal.SIGUSR1))]


def test_locks_wait_or_report_busy(windows, tmp_path):
    path = tmp_path / "x.lock"
    entered = threading.Event()

    def second() -> None:
        with storage.lock(path):
            entered.set()

    thread = threading.Thread(target=second)
    with storage.lock(path):
        with pytest.raises(BlockingIOError), storage.lock(path, blocking=False):
            pass
        with pytest.raises(Refused, match="in use"), storage.lock(path, blocking=False, busy="in use"):
            pass
        thread.start()
        assert not entered.wait(0.3)
    assert entered.wait(10)
    thread.join()
    with storage.lock(path, blocking=False):  # Released, and usable again.
        pass


def test_a_lock_file_that_cannot_be_opened_is_not_reported_as_busy(tmp_path):
    (tmp_path / "x.lock").mkdir()
    with pytest.raises(OSError) as error, storage.lock(tmp_path / "x.lock", blocking=False, busy="in use"):
        pass
    assert not isinstance(error.value, (BlockingIOError, Refused))


def test_read_only_files_can_be_replaced_and_deleted(windows, tmp_path):
    def read_only(path: Path) -> Path:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"old")
        path.chmod(0o444)
        return path

    # The rule is in force: without help, neither step works.
    with pytest.raises(PermissionError):
        os.unlink(read_only(tmp_path / "control"))

    storage.put(read_only(tmp_path / "put"), b"new")
    assert (tmp_path / "put").read_bytes() == b"new"
    (tmp_path / "source").write_bytes(b"moved")
    storage.rename(tmp_path / "source", read_only(tmp_path / "rename"))
    assert (tmp_path / "rename").read_bytes() == b"moved"
    storage.remove(read_only(tmp_path / "remove"))
    read_only(tmp_path / "tree/inner" / DB)
    store._chmod_readonly_tree(tmp_path / "tree")
    storage.remove_tree(tmp_path / "tree")
    assert not (tmp_path / "remove").exists() and not (tmp_path / "tree").exists()
    storage.put(tmp_path / "final", b"x", mode=0o444)
    storage.put(tmp_path / "final", b"y", mode=0o444)
    assert not list(tmp_path.glob(".genome-temp-*"))


def test_windows_sync_upgrade_and_withdrawal_with_an_open_database(windows, fake_genome_sync, monkeypatch):
    """The full life of a folder. Another program holds the database open at the two worst moments."""
    client, root = fake_genome_sync, fake_genome_sync.destination
    remote = Path(client.environment["FAKE_B2_ROOT"])
    monkeypatch.setenv("XDG_CONFIG_HOME", client.environment["XDG_CONFIG_HOME"])
    config.save(config.Config("tester", str(root), "fake-id", "fake-key"))

    def database() -> Path:
        return store.generation_dir(root, store.load_local_state(root)["active_prefix"]) / DB

    first = run_cli(client, "sync", "--yes")
    assert first.returncode == 0, first.stdout + first.stderr
    assert run_cli(client, "local", "verify", str(root)).returncode == 0
    old = database()

    publish_generation(remote, generation=2, control_seq=2)
    with windows(old):
        upgrade = run_cli(client, "sync", "--yes", "--only", "results")
        assert upgrade.returncode == 1 and "Traceback" not in upgrade.stderr
        assert "Close any open genome-sync/DuckDB query and retry" in upgrade.stderr
        assert store.load_local_state(root)["active_generation"] == 2 and old.is_file()
        assert run_cli(client, "query", str(root), stdin="SELECT 1 AS ok").returncode == 0
    again = run_cli(client, "sync", "--yes", "--only", "results")
    assert again.returncode == 0 and not old.parent.exists(), again.stderr

    current = database()
    withdrawn = {
        "generation": 2,
        "manifest_sha256": store.load_local_state(root)["active_manifest_sha256"],
        "reason": "recalled",
        "withdrawn_at": "2026-12-29T13:00:00Z",
    }
    publish_withdrawal(remote, control_seq=3, minimum_generation=3, withdrawn_generations=[withdrawn])
    with windows(current):
        recall = run_cli(client, "sync", "--yes")
        assert recall.returncode == 1 and "Close any open" in recall.stderr and current.parent.name in recall.stderr
        assert store.load_local_state(root)["status"] == "WITHDRAWN" and not (root / REPORT).exists()
        assert run_cli(client, "local", "gc", str(root)).returncode == 1
        assert run_cli(client, "query", str(root), stdin="SELECT 1").returncode == 3
    assert run_cli(client, "local", "gc", str(root)).returncode == 0
    assert not current.parent.exists()


def test_windows_file_modes_do_not_matter(windows, tmp_path, monkeypatch):
    """Windows reports 0o666 for every writable file, so a mode check would never settle."""
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))
    config.save(config.Config("tester", str(tmp_path / "Genome"), "id", "key"))
    config.path().chmod(0o666)
    monkeypatch.setattr(Path, "chmod", lambda *_: pytest.fail("changed a mode"))
    assert config.load().donor == "tester"


@posix  # Windows cannot store the test data itself.
def test_windows_refuses_names_with_a_drive_or_stream(windows, fake_genome_sync):
    """`folder / "C:/x"` leaves the folder on Windows. The signed format allows that name."""
    assert wire._safe_rel_path("C:/reads.bam")
    client = fake_genome_sync
    remote = Path(client.environment["FAKE_B2_ROOT"])
    publish_generation(remote, labs={"labs/sr_1/reads:x.bam": ("sr_1", b"R", None)})
    run = run_cli(
        client, "sync", "--yes", "--dest", str(client.destination), "tester",
        env={"B2_APPLICATION_KEY_ID": "id", "B2_APPLICATION_KEY": "key"},
    )
    assert run.returncode == 1 and "Windows cannot store" in run.stderr


def test_windows_never_replaces_the_running_program(windows, monkeypatch, capsys):
    monkeypatch.delenv(cli.DISABLE_VARIABLE, raising=False)
    monkeypatch.setattr(cli, "_is_development_checkout", lambda: False)
    monkeypatch.setattr(cli.subprocess, "run", lambda *_, **__: pytest.fail("started an update"))
    assert cli._refresh_from_source() is False
    assert "uv tool install --force" in capsys.readouterr().err


def test_windows_paths_are_removed_from_sql_errors():
    from genome_sync.query import _sanitize_sql_error

    _, text = _sanitize_sql_error(ValueError(r'cannot open C:\Users\me\Genome\x.csv or D:/data/y.csv or /home/me/z'))
    assert text == "cannot open <path> or <path> or <path>"


@pytest.mark.parametrize("platform", ["cygwin", "msys", "linux"])
def test_unsupported_systems_stop_before_update(monkeypatch, platform):
    monkeypatch.setattr(sys, "platform", platform)
    monkeypatch.setattr(os, "uname", lambda: SimpleNamespace(release="4.4.0-Microsoft"), raising=False)
    monkeypatch.setattr(cli, "_refresh_from_source", lambda: pytest.fail("attempted a network update"))
    with pytest.raises(SystemExit, match="WSL2"):
        cli.main([])


@posix
def test_wsl2_refuses_a_windows_drive(monkeypatch):
    monkeypatch.setattr(cli, "_is_wsl", lambda: True)
    with pytest.raises(cli.Refused, match="Linux home"):
        cli._folder("/mnt/c/Users/me/Genome")
    assert cli._folder("/mnt/data/Genome").name == "Genome"


def test_doctor_checks_config_folder_and_duckdb_offline(fake_genome_sync, monkeypatch):
    client = fake_genome_sync
    monkeypatch.setenv("XDG_CONFIG_HOME", client.environment["XDG_CONFIG_HOME"])
    monkeypatch.setattr(cli, "_refresh_from_source", lambda: pytest.fail("attempted a network update"))
    fresh = run_cli(client, "doctor")
    assert fresh.returncode == 0 and "not activated yet" in fresh.stdout, fresh.stdout
    assert "DuckDB" in fresh.stdout and not client.config_file.exists()

    config.save(config.Config("tester", str(client.destination), "id", "secret-key"))
    ready = run_cli(client, "doctor")
    assert ready.returncode == 0 and "(activated)" in ready.stdout and "secret-key" not in ready.stdout

    client.destination.write_text("a file, not a folder")
    broken = run_cli(client, "doctor")
    assert broken.returncode == 1 and "FAILED  folder" in broken.stdout and "ok      database" in broken.stdout
