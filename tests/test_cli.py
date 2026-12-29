from __future__ import annotations

import hashlib
import os
import shlex
import shutil
import signal
import subprocess
import sys
import time
from importlib import resources
from pathlib import Path
from types import SimpleNamespace

import pytest
import test_native_activation as _native
from test_native_activation import package, sync
from test_sync_integration import _write_results_withdrawal

from genome_sync import cli

delivery_bytes = _native.delivery_bytes


def _fake_uv(directory: Path, body: str) -> Path:
    """Install a fake `uv` on PATH so no test ever reaches the network.

    PATH may hold only this folder. So the interpreter is absolute, and a body that
    runs there uses Bash builtins and absolute commands. Anything else exits 127.
    """

    directory.mkdir(parents=True, exist_ok=True)
    executable = directory / "uv"
    executable.write_text(f"#!/bin/bash\n{body}\n", encoding="utf-8")
    executable.chmod(0o700)
    return executable


def test_source_tree_is_detected_as_a_development_checkout() -> None:
    # This is what keeps the suite off the network: an editable install resolves
    # to src/genome_sync/, whose grandparent holds pyproject.toml.
    assert cli._is_development_checkout() is True


def test_refresh_is_skipped_for_a_development_checkout(tmp_path: Path) -> None:
    marker = tmp_path / "ran"
    _fake_uv(tmp_path / "bin", f": > {shlex.quote(str(marker))}")
    environment = dict(os.environ, PATH=str(tmp_path / "bin"))
    with pytest.MonkeyPatch.context() as patch:
        for name, value in environment.items():
            patch.setenv(name, value)
        patch.delenv(cli.DISABLE_VARIABLE, raising=False)
        cli._refresh_from_source()
        assert not marker.exists()
        # The same uv does run for an installed copy, so the marker can tell the difference.
        patch.setattr(cli, "_is_development_checkout", lambda: False)
        cli._refresh_from_source()
    assert marker.exists()


def test_refresh_is_skipped_when_explicitly_disabled(tmp_path: Path) -> None:
    marker = tmp_path / "ran"
    _fake_uv(tmp_path / "bin", f": > {shlex.quote(str(marker))}")
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("PATH", str(tmp_path / "bin"))
        patch.setenv(cli.DISABLE_VARIABLE, "1")
        patch.setattr(cli, "_is_development_checkout", lambda: False)
        cli._refresh_from_source()
        assert not marker.exists()
        # The same uv does run without the variable, so the marker can tell the difference.
        patch.delenv(cli.DISABLE_VARIABLE)
        cli._refresh_from_source()
    assert marker.exists()


@pytest.mark.parametrize(
    "body",
    [
        "exit 1",  # a failed publish or resolution error
        "echo 'fatal: unable to access' >&2; exit 128",  # GitHub unreachable
    ],
)
def test_refresh_failure_is_never_fatal(tmp_path: Path, capsys, body: str) -> None:
    # The donor's data lives in B2. A GitHub problem must cost them a newer
    # client, never the ability to synchronize.
    marker = tmp_path / "ran"
    _fake_uv(tmp_path / "bin", f": > {shlex.quote(str(marker))}; {body}")
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("PATH", str(tmp_path / "bin"))
        patch.delenv(cli.DISABLE_VARIABLE, raising=False)
        patch.setattr(cli, "_is_development_checkout", lambda: False)
        cli._refresh_from_source()  # must return, not raise
    assert marker.exists()
    assert capsys.readouterr().err.splitlines()[1:] == ["genome-sync could not update itself. The installed version runs."]


@pytest.mark.parametrize("state", ["unread update", "withdrawal beside lab files", "damaged manifest"])
def test_the_program_updates_itself_before_any_step_on_the_data(fake_genome_sync, delivery_bytes, tmp_path, state) -> None:
    """A folder that this version cannot move on is freed by the next version. So that one must always arrive."""
    client, root = fake_genome_sync, fake_genome_sync.destination
    package(client, delivery_bytes, 1)
    sync(client)
    if state == "unread update":
        package(client, delivery_bytes, 2)
        sync(client, fail="could not capture", environment={**client.environment, "FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "shortread/_COMPLETE.json"})
        package(client, delivery_bytes, 3)
    elif state == "withdrawal beside lab files":
        _write_results_withdrawal(client)
        sync(client, "--only", "lab")
    elif state == "damaged manifest":
        (root / ".genome-manifest.json").write_bytes(b"{")
    before = {path: path.read_bytes() for path in root.rglob("*") if path.is_file()}
    # An installed copy, the real order of calls, and a uv that brings the next version.
    site, record, bin = tmp_path / "site", tmp_path / "calls", Path(client.environment["PATH"].split(":")[0])
    shutil.copytree(Path(cli.__file__).parent, site / "genome_sync")
    (site / "genome_sync-0.dist-info").mkdir()
    (site / "genome_sync-0.dist-info/METADATA").write_text("Name: genome-sync\nVersion: 0\n")
    (site / "genome_sync-0.dist-info/direct_url.json").write_text('{"vcs_info": {"commit_id": "old"}}')
    for name in ("uv", "uvx"):
        (bin / name).unlink()
    quoted_record = shlex.quote(str(record))
    quoted_script = shlex.quote(str(site / "genome_sync/download-genome.sh"))
    _fake_uv(bin, f"""echo "uv $*" >> {quoted_record}
case "$*" in *--offline*)
  # Ctrl-C reaches every process of the terminal's group. It must not stop the switch, and it must work again after it.
  [ $(ps -o pgid= -p $$) != $(ps -o pgid= -p $PPID) ] && kill -INT $PPID || exit 1
  sleep 1
  echo 'sh -c "kill -INT \\$\\$; echo Ctrl-C is dead"; echo "next version runs: $*"' > {quoted_script}; exit ;;
esac
new="$UV_TOOL_DIR/genome-sync/lib/python3/site-packages/genome_sync-1.dist-info"
mkdir -p "$new"; echo '{{"vcs_info": {{"commit_id": "new"}}}}' > "$new/direct_url.json"
mkdir "$UV_TOOL_BIN_DIR"; printf '#!/bin/sh\\n[ "$*" = --help ]\\n' > "$UV_TOOL_BIN_DIR/genome-sync"; chmod 700 "$UV_TOOL_BIN_DIR/genome-sync\"""")
    (bin / "uvx").write_text(f"#!/bin/bash\necho uvx >> {quoted_record}\nexit 1\n")
    (bin / "uvx").chmod(0o755)
    run = subprocess.run(
        [sys.executable, "-c", "from genome_sync.cli import main; main()", "sync", "--yes"],
        check=False,
        text=True,
        capture_output=True,
        env={**client.environment, "PYTHONPATH": str(site)},
        cwd=tmp_path,
    )
    assert run.stdout == "next version runs: sync --yes\n", run.stdout + run.stderr
    [download, switch] = record.read_text().splitlines()
    assert download.endswith("genome-sync@released") and switch.endswith("--offline git+https://github.com/markusstrasser/genome-sync@new")
    assert {path: path.read_bytes() for path in root.rglob("*") if path.is_file()} == before


def test_a_new_version_that_does_not_start_is_not_installed(tmp_path: Path, capsys) -> None:
    calls = tmp_path / "calls"
    _fake_uv(tmp_path / "bin", f"""echo "$*" >> {shlex.quote(str(calls))}
new="$UV_TOOL_DIR/genome-sync/lib/python3/site-packages/genome_sync-1.dist-info"
mkdir -p "$new" "$UV_TOOL_BIN_DIR"; echo '{{"vcs_info": {{"commit_id": "new"}}}}' > "$new/direct_url.json"
printf '#!/bin/sh\\necho ImportError >&2; exit 1\\n' > "$UV_TOOL_BIN_DIR/genome-sync"; chmod 700 "$UV_TOOL_BIN_DIR/genome-sync\"""")
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("PATH", f"{tmp_path / 'bin'}:{os.environ['PATH']}")
        patch.delenv(cli.DISABLE_VARIABLE, raising=False)
        patch.setattr(cli, "_is_development_checkout", lambda: False)
        patch.setattr(cli.metadata, "distribution", lambda name: SimpleNamespace(read_text=lambda file: None))
        cli._refresh_from_source()
    [download] = calls.read_text().splitlines()
    assert download.endswith("genome-sync@released")
    assert capsys.readouterr().err.splitlines()[1:] == ["The new version of genome-sync does not start. The installed version runs."]


def test_ctrl_c_goes_on_with_the_installed_version(tmp_path: Path) -> None:
    site = tmp_path / "site"
    shutil.copytree(Path(cli.__file__).parent, site / "genome_sync")
    (site / "genome_sync/download-genome.sh").write_text('echo "installed version runs: $*"\n')
    _fake_uv(tmp_path / "bin", "exec sleep 30")
    environment = {**os.environ, "PATH": f"{tmp_path / 'bin'}:{os.environ['PATH']}", "PYTHONPATH": str(site)}
    environment.pop(cli.DISABLE_VARIABLE, None)
    run = subprocess.Popen([sys.executable, "-c", "from genome_sync.cli import main; main()", "sync"], text=True, env=environment,
                           cwd=tmp_path, stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True)
    assert run.stderr is not None and run.stderr.readline().endswith("Ctrl-C goes on with the installed one.\n")
    time.sleep(0.5)
    os.killpg(run.pid, signal.SIGINT)
    out, err = run.communicate(timeout=20)
    assert (out, err, run.returncode) == ("installed version runs: sync\n", "The installed version runs.\n", 0)


def test_a_killed_download_leaves_the_command_alone(tmp_path: Path, capsys) -> None:
    tool = tmp_path / "command"
    tool.touch()
    # uv removes the command in its own place first. The download must have another place.
    _fake_uv(tmp_path / "bin", f'[ -n "$UV_TOOL_BIN_DIR" ] || rm {shlex.quote(str(tool))}; exec sleep 30')
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("PATH", f"{tmp_path / 'bin'}:{os.environ['PATH']}")
        patch.delenv(cli.DISABLE_VARIABLE, raising=False)
        patch.delenv("UV_TOOL_BIN_DIR", raising=False)
        patch.setattr(cli, "_is_development_checkout", lambda: False)
        patch.setattr(cli, "DOWNLOAD_LIMIT_SECONDS", 1)
        cli._refresh_from_source()
    assert tool.exists()
    assert capsys.readouterr().err.splitlines()[1:] == ["genome-sync could not update itself. The installed version runs."]


def test_refresh_timeout_is_never_fatal(tmp_path: Path, capsys) -> None:
    _fake_uv(tmp_path / "bin", "exec /bin/sleep 30")
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("PATH", str(tmp_path / "bin"))
        patch.delenv(cli.DISABLE_VARIABLE, raising=False)
        patch.setattr(cli, "_is_development_checkout", lambda: False)
        patch.setattr(cli, "DOWNLOAD_LIMIT_SECONDS", 1)
        started = time.monotonic()
        cli._refresh_from_source()  # must return, not hang or raise
        # A uv that does not start returns at once. Only a uv that still runs reaches the limit.
        assert 1 <= time.monotonic() - started < 20
    assert capsys.readouterr().err.splitlines()[1:] == ["genome-sync could not update itself. The installed version runs."]


def test_refresh_without_uv_on_path_is_never_fatal(tmp_path: Path) -> None:
    empty = tmp_path / "empty"
    empty.mkdir()
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("PATH", str(empty))
        patch.delenv(cli.DISABLE_VARIABLE, raising=False)
        patch.setattr(cli, "_is_development_checkout", lambda: False)
        cli._refresh_from_source()  # must return, not raise


def test_refresh_strips_b2_credentials_from_subprocesses(tmp_path: Path) -> None:
    log = tmp_path / "env.log"
    quoted_log = shlex.quote(str(log))
    _fake_uv(tmp_path / "bin", f"""
printf 'uv:%s:%s:%s\\n' "$*" "${{B2_APPLICATION_KEY_ID-UNSET}}" "${{B2_APPLICATION_KEY-UNSET}}" >> {quoted_log}
case "$*" in *--offline*) exit 0 ;; esac
new="$UV_TOOL_DIR/genome-sync/lib/python3/site-packages/genome_sync-1.dist-info"
mkdir -p "$new" "$UV_TOOL_BIN_DIR"
echo '{{"vcs_info": {{"commit_id": "new"}}}}' > "$new/direct_url.json"
cat > "$UV_TOOL_BIN_DIR/genome-sync" << 'EOF'
#!/bin/sh
printf 'probe:%s:%s\\n' "${{B2_APPLICATION_KEY_ID-UNSET}}" "${{B2_APPLICATION_KEY-UNSET}}" >> {quoted_log}
exit 0
EOF
chmod 700 "$UV_TOOL_BIN_DIR/genome-sync"
""")
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("PATH", f"{tmp_path / 'bin'}:{os.environ['PATH']}")
        patch.setenv("B2_APPLICATION_KEY_ID", "leaked-key-id")
        patch.setenv("B2_APPLICATION_KEY", "leaked-app-key")
        patch.delenv(cli.DISABLE_VARIABLE, raising=False)
        patch.setattr(cli, "_is_development_checkout", lambda: False)
        patch.setattr(cli.metadata, "distribution", lambda name: SimpleNamespace(read_text=lambda file: '{"vcs_info": {"commit_id": "old"}}'))
        cli._refresh_from_source()
        # Parent process still keeps credentials for the subsequent execv into download-genome.sh.
        assert os.environ["B2_APPLICATION_KEY_ID"] == "leaked-key-id"
        assert os.environ["B2_APPLICATION_KEY"] == "leaked-app-key"
    lines = log.read_text().splitlines()
    assert len(lines) == 3, lines
    assert lines[0].endswith(":UNSET:UNSET") and "genome-sync@released" in lines[0]
    assert lines[1] == "probe:UNSET:UNSET"
    assert lines[2].endswith(":UNSET:UNSET") and "--offline" in lines[2]
    assert "leaked-key-id" not in log.read_text() and "leaked-app-key" not in log.read_text()


def test_donors_track_the_released_branch_not_main() -> None:
    # main is a candidate branch. Pointing donors at it would make every push a
    # release, which is how the 2026-08-06 b2 process leak reached a pushed commit.
    assert cli.SOURCE == "git+https://github.com/markusstrasser/genome-sync@released"
    assert not cli.SOURCE.endswith("@main")


def test_bundled_client_is_the_checkout_resource() -> None:
    checkout = Path(__file__).parents[1] / "src" / "genome_sync" / "download-genome.sh"
    installed = resources.files("genome_sync").joinpath("download-genome.sh").read_bytes()
    assert hashlib.sha256(installed).digest() == hashlib.sha256(checkout.read_bytes()).digest()


def test_console_preserves_bash_exit_code() -> None:
    command = Path(os.environ["VIRTUAL_ENV"]) / "bin" / "genome-sync"
    completed = subprocess.run(
        [command, "--definitely-not-an-option"],
        text=True,
        capture_output=True,
        check=False,
    )
    assert completed.returncode == 1
    assert "unknown option" in completed.stderr


def test_console_hands_its_interpreter_to_the_engine(tmp_path: Path) -> None:
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    fake_bash = fake_bin / "bash"
    fake_bash.write_text(
        "#!/usr/bin/python3\nimport os\nprint(os.environ.get('GENOME_SYNC_PYTHON', ''))\n",
        encoding="utf-8",
    )
    fake_bash.chmod(0o700)
    command = Path(os.environ["VIRTUAL_ENV"]) / "bin" / "genome-sync"
    environment = os.environ.copy()
    environment["PATH"] = str(fake_bin)
    environment.pop("GENOME_SYNC_PYTHON", None)
    completed = subprocess.run(
        [command, "--help"], env=environment, text=True, capture_output=True, check=True
    )
    handed = Path(completed.stdout.strip())
    assert handed.is_file()
    version = subprocess.run(
        [handed, "-c", "import sys; print(sys.version_info >= (3, 10))"],
        text=True,
        capture_output=True,
        check=True,
    )
    assert version.stdout.strip() == "True"


def test_console_process_receives_signals_after_exec(tmp_path: Path) -> None:
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    fake_bash = fake_bin / "bash"
    fake_bash.write_text(
        "#!/usr/bin/python3\nimport time\ntime.sleep(60)\n",
        encoding="utf-8",
    )
    fake_bash.chmod(0o700)
    command = Path(os.environ["VIRTUAL_ENV"]) / "bin" / "genome-sync"
    environment = os.environ.copy()
    environment["PATH"] = str(fake_bin)
    process = subprocess.Popen([command, "--help"], env=environment)
    try:
        time.sleep(0.2)
        os.kill(process.pid, signal.SIGTERM)
        assert process.wait(timeout=5) == -signal.SIGTERM
    finally:
        if process.poll() is None:
            process.kill()


def test_standalone_fake_tools_survive_child_process_exit(tmp_path: Path) -> None:
    tests_dir = Path(__file__).resolve().parent
    work = tmp_path / "standalone"
    work.mkdir()
    script = (
        "import sys; from pathlib import Path; "
        f"sys.path.insert(0, {str(tests_dir)!r}); "
        "import conftest; "
        f"conftest.make_fake_genome_sync(Path({str(work)!r}))"
    )
    subprocess.run([sys.executable, "-c", script], check=True)
    for name in ("uv", "uvx", "sleep"):
        tool = work / "bin" / name
        assert tool.is_file() and not tool.is_symlink()
    env = {"FAKE_B2_ROOT": str(work / "remote"), "PATH": "/usr/bin:/bin"}
    uv_res = subprocess.run(
        [work / "bin" / "uv", "run", "status", "unused1", "unused2"],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "credential_present=true" in uv_res.stdout
    uvx_res = subprocess.run(
        [work / "bin" / "uvx", "b2", "account", "authorize"],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert uvx_res.returncode == 0
    trap = subprocess.run(
        [work / "bin" / "uv", "tool", "install"],
        env={"FAKE_B2_ROOT": str(work / "remote"), "PATH": ""},
        capture_output=True,
        text=True,
        check=False,
    )
    assert trap.returncode == 1
    assert "self-update forbidden" in trap.stderr
    assert (work / "self-update-attempted").is_file()
