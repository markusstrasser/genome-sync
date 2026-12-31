from __future__ import annotations

import os
import shlex
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
from conftest import SETUP_KEYS, publish_generation, publish_withdrawal, run_cli

from genome_sync import cli, store

SOURCE_CLI = Path(__file__).resolve().parents[1] / "src" / "genome_sync" / "cli.py"


def _fake_uv(directory: Path, body: str) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    executable = directory / "uv"
    executable.write_text(f"#!/bin/bash\n{body}\n", encoding="utf-8")
    executable.chmod(0o700)
    return executable


def _sync(client, *args: str, fail: str | None = None, environment: dict[str, str] | None = None) -> None:
    env = {**(environment or {}), **SETUP_KEYS}
    proc = run_cli(client, "--yes", "-d", str(client.destination), *args, client.donor, env=env)
    if fail is None:
        assert proc.returncode == 0, proc.stdout + proc.stderr
    else:
        assert proc.returncode != 0 and fail in (proc.stdout + proc.stderr), proc.stdout + proc.stderr


def test_development_checkout_matches_the_import_location() -> None:
    assert cli._is_development_checkout() == (Path(cli.__file__).resolve() == SOURCE_CLI)


def test_refresh_is_skipped_for_a_development_checkout(tmp_path: Path) -> None:
    marker = tmp_path / "ran"
    _fake_uv(tmp_path / "bin", f": > {shlex.quote(str(marker))}")
    environment = dict(os.environ, PATH=str(tmp_path / "bin"))
    with pytest.MonkeyPatch.context() as patch:
        for name, value in environment.items():
            patch.setenv(name, value)
        patch.delenv(cli.DISABLE_VARIABLE, raising=False)
        patch.setattr(cli, "__file__", str(SOURCE_CLI))
        cli._refresh_from_source()
        assert not marker.exists()
        patch.setattr(cli, "__file__", str(tmp_path / "site-packages" / "genome_sync" / "cli.py"))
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
        patch.delenv(cli.DISABLE_VARIABLE)
        cli._refresh_from_source()
    assert marker.exists()


@pytest.mark.parametrize(
    "body",
    [
        "exit 1",
        "echo 'fatal: unable to access' >&2; exit 128",
    ],
)
def test_refresh_failure_is_never_fatal(tmp_path: Path, capsys, body: str) -> None:
    marker = tmp_path / "ran"
    _fake_uv(tmp_path / "bin", f": > {shlex.quote(str(marker))}; {body}")
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("PATH", str(tmp_path / "bin"))
        patch.delenv(cli.DISABLE_VARIABLE, raising=False)
        patch.setattr(cli, "_is_development_checkout", lambda: False)
        cli._refresh_from_source()
    assert marker.exists()
    assert capsys.readouterr().err.splitlines()[1:] == [
        "genome-sync could not update itself. The installed version runs."
    ]


@pytest.mark.parametrize("state", ["unread update", "withdrawal", "damaged state"])
def test_the_program_updates_itself_before_any_step_on_the_data(fake_genome_sync, tmp_path, state) -> None:
    """A folder that this version cannot move on is freed by the next version."""
    client, root = fake_genome_sync, fake_genome_sync.destination
    remote_root = Path(client.environment["FAKE_B2_ROOT"])
    _sync(client)
    if state == "unread update":
        publish_generation(remote_root, donor=client.donor, generation=2, control_seq=2)
        _sync(
            client,
            "--only",
            "results",
            fail="manifest.json",
            environment={"FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "manifest.json"},
        )
    elif state == "withdrawal":
        gen1_sha = store.load_local_state(root)["active_manifest_sha256"]
        publish_withdrawal(
            remote_root,
            donor=client.donor,
            control_seq=2,
            minimum_generation=2,
            withdrawn_generations=[{
                "generation": 1,
                "manifest_sha256": gen1_sha,
                "reason": "recalled",
                "withdrawn_at": "2026-12-29T13:00:00Z",
            }],
        )
        _sync(client, "--only", "results")
    elif state == "damaged state":
        store.state_path(root).write_bytes(b"{")
    before = {path: path.read_bytes() for path in root.rglob("*") if path.is_file()}

    site, record, bin_dir = tmp_path / "site", tmp_path / "calls", tmp_path / "bin"
    shutil.copytree(Path(cli.__file__).parent, site / "genome_sync")
    (site / "genome_sync-0.dist-info").mkdir()
    (site / "genome_sync-0.dist-info/METADATA").write_text("Name: genome-sync\nVersion: 0\n")
    (site / "genome_sync-0.dist-info/direct_url.json").write_text('{"vcs_info": {"commit_id": "old"}}')
    quoted_record = shlex.quote(str(record))
    quoted_script = shlex.quote(str(site / "genome_sync/__main__.py"))
    _fake_uv(
        bin_dir,
        f"""echo "uv $*" >> {quoted_record}
case "$*" in *--offline*)
  [ $(ps -o pgid= -p $$) != $(ps -o pgid= -p $PPID) ] && kill -INT $PPID || exit 1
  sleep 1
  echo 'import signal, sys; assert signal.getsignal(signal.SIGINT) is signal.default_int_handler; print("next version runs:", *sys.argv[1:])' > {quoted_script}; exit ;;
esac
new="$UV_TOOL_DIR/genome-sync/lib/python3/site-packages/genome_sync-1.dist-info"
mkdir -p "$new"; echo '{{"vcs_info": {{"commit_id": "new"}}}}' > "$new/direct_url.json"
mkdir "$UV_TOOL_BIN_DIR"; printf '#!/bin/sh\\n[ "$*" = --help ]\\n' > "$UV_TOOL_BIN_DIR/genome-sync"; chmod 700 "$UV_TOOL_BIN_DIR/genome-sync\"""",
    )
    environment = {**client.environment, "PATH": f"{bin_dir}:{os.environ['PATH']}", "PYTHONPATH": str(site)}
    environment.pop(cli.DISABLE_VARIABLE)
    run = subprocess.run(
        [sys.executable, "-c", "from genome_sync.cli import main; main()", "sync", "--yes"],
        check=False,
        text=True,
        capture_output=True,
        env=environment,
        cwd=tmp_path,
    )
    assert run.stdout == "next version runs: sync --yes\n", run.stdout + run.stderr
    [download, switch] = record.read_text().splitlines()
    assert download.endswith("genome-sync@released") and switch.endswith(
        "--offline git+https://github.com/markusstrasser/genome-sync@new"
    )
    assert {path: path.read_bytes() for path in root.rglob("*") if path.is_file()} == before


def test_a_new_version_that_does_not_start_is_not_installed(tmp_path: Path, capsys) -> None:
    calls = tmp_path / "calls"
    _fake_uv(
        tmp_path / "bin",
        f"""echo "$*" >> {shlex.quote(str(calls))}
new="$UV_TOOL_DIR/genome-sync/lib/python3/site-packages/genome_sync-1.dist-info"
mkdir -p "$new" "$UV_TOOL_BIN_DIR"; echo '{{"vcs_info": {{"commit_id": "new"}}}}' > "$new/direct_url.json"
printf '#!/bin/sh\\necho ImportError >&2; exit 1\\n' > "$UV_TOOL_BIN_DIR/genome-sync"; chmod 700 "$UV_TOOL_BIN_DIR/genome-sync\"""",
    )
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("PATH", f"{tmp_path / 'bin'}:{os.environ['PATH']}")
        patch.delenv(cli.DISABLE_VARIABLE, raising=False)
        patch.setattr(cli, "_is_development_checkout", lambda: False)
        patch.setattr(cli.metadata, "distribution", lambda name: SimpleNamespace(read_text=lambda file: None))
        cli._refresh_from_source()
    [download] = calls.read_text().splitlines()
    assert download.endswith("genome-sync@released")
    assert capsys.readouterr().err.splitlines()[1:] == [
        "The new version of genome-sync does not start. The installed version runs."
    ]


def test_ctrl_c_goes_on_with_the_installed_version(tmp_path: Path) -> None:
    site = tmp_path / "site"
    shutil.copytree(Path(cli.__file__).parent, site / "genome_sync")
    _fake_uv(tmp_path / "bin", "exec sleep 30")
    environment = {**os.environ, "PATH": f"{tmp_path / 'bin'}:{os.environ['PATH']}", "PYTHONPATH": str(site)}
    environment["XDG_CONFIG_HOME"] = str(tmp_path / "config")
    environment.pop(cli.DISABLE_VARIABLE, None)
    run = subprocess.Popen(
        [sys.executable, "-c", "from genome_sync.cli import main; main()", "sync"],
        text=True,
        env=environment,
        cwd=tmp_path,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
    )
    assert run.stderr is not None and run.stderr.readline().endswith("Ctrl-C goes on with the installed one.\n")
    time.sleep(0.5)
    os.killpg(run.pid, signal.SIGINT)
    out, err = run.communicate(timeout=20)
    # The installed version goes on. It has no configuration here, so it says so and stops.
    assert (out, err.splitlines()[0], run.returncode) == ("", "The installed version runs.", 1)
    assert "Run genome-sync activate" in err


def test_a_killed_download_leaves_the_command_alone(tmp_path: Path, capsys) -> None:
    tool = tmp_path / "command"
    tool.touch()
    _fake_uv(tmp_path / "bin", f'[ -n "$UV_TOOL_BIN_DIR" ] || rm {shlex.quote(str(tool))}; exec sleep 30')
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("PATH", f"{tmp_path / 'bin'}:{os.environ['PATH']}")
        patch.delenv(cli.DISABLE_VARIABLE, raising=False)
        patch.delenv("UV_TOOL_BIN_DIR", raising=False)
        patch.setattr(cli, "_is_development_checkout", lambda: False)
        patch.setattr(cli, "DOWNLOAD_LIMIT_SECONDS", 1)
        cli._refresh_from_source()
    assert tool.exists()
    assert capsys.readouterr().err.splitlines()[1:] == [
        "genome-sync could not update itself. The installed version runs."
    ]


def test_refresh_timeout_is_never_fatal(tmp_path: Path, capsys) -> None:
    _fake_uv(tmp_path / "bin", "exec /bin/sleep 30")
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("PATH", str(tmp_path / "bin"))
        patch.delenv(cli.DISABLE_VARIABLE, raising=False)
        patch.setattr(cli, "_is_development_checkout", lambda: False)
        patch.setattr(cli, "DOWNLOAD_LIMIT_SECONDS", 1)
        started = time.monotonic()
        cli._refresh_from_source()
        assert 1 <= time.monotonic() - started < 20
    assert capsys.readouterr().err.splitlines()[1:] == [
        "genome-sync could not update itself. The installed version runs."
    ]


def test_refresh_without_uv_on_path_is_never_fatal(tmp_path: Path) -> None:
    empty = tmp_path / "empty"
    empty.mkdir()
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("PATH", str(empty))
        patch.delenv(cli.DISABLE_VARIABLE, raising=False)
        patch.setattr(cli, "_is_development_checkout", lambda: False)
        cli._refresh_from_source()


def test_refresh_strips_b2_credentials_from_subprocesses(tmp_path: Path) -> None:
    log = tmp_path / "env.log"
    quoted_log = shlex.quote(str(log))
    _fake_uv(
        tmp_path / "bin",
        f"""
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
""",
    )
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("PATH", f"{tmp_path / 'bin'}:{os.environ['PATH']}")
        patch.setenv("B2_APPLICATION_KEY_ID", "leaked-key-id")
        patch.setenv("B2_APPLICATION_KEY", "leaked-app-key")
        patch.delenv(cli.DISABLE_VARIABLE, raising=False)
        patch.setattr(cli, "_is_development_checkout", lambda: False)
        patch.setattr(
            cli.metadata,
            "distribution",
            lambda name: SimpleNamespace(read_text=lambda file: '{"vcs_info": {"commit_id": "old"}}'),
        )
        cli._refresh_from_source()
        assert os.environ["B2_APPLICATION_KEY_ID"] == "leaked-key-id"
        assert os.environ["B2_APPLICATION_KEY"] == "leaked-app-key"
    lines = log.read_text().splitlines()
    assert len(lines) == 3, lines
    assert lines[0].endswith(":UNSET:UNSET") and "genome-sync@released" in lines[0]
    assert lines[1] == "probe:UNSET:UNSET"
    assert lines[2].endswith(":UNSET:UNSET") and "--offline" in lines[2]
    assert "leaked-key-id" not in log.read_text() and "leaked-app-key" not in log.read_text()


def test_donors_track_the_released_branch_not_main() -> None:
    assert cli.SOURCE == "git+https://github.com/markusstrasser/genome-sync@released"
    assert not cli.SOURCE.endswith("@main")


def test_help_version_and_errors_of_the_installed_command(tmp_path: Path) -> None:
    command = Path(os.environ["VIRTUAL_ENV"]) / "bin" / "genome-sync"
    environment = {**os.environ, "XDG_CONFIG_HOME": str(tmp_path), cli.DISABLE_VARIABLE: "1"}

    def run(*args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run([command, *args], env=environment, text=True, capture_output=True, check=False)

    shown = run("--help")
    assert shown.returncode == 0 and "genome-sync activate" in shown.stdout
    assert run("--version").stdout.startswith("genome-sync ")
    unknown = run("--definitely-not-an-option")
    assert unknown.returncode == 2 and "unrecognized arguments" in unknown.stderr
    unset = run("sync")
    assert unset.returncode == 1 and "Run genome-sync activate" in unset.stderr and "Traceback" not in unset.stderr
    typo = run("synk")
    assert typo.returncode == 1 and "genome-sync --help" in typo.stderr


def test_no_bash_or_credential_store_is_left() -> None:
    package = Path(cli.__file__).parent
    assert not list(package.glob("*.sh"))
    source = "".join(path.read_text(encoding="utf-8") for path in package.glob("*.py")).lower()
    assert not [word for word in ("import keyring", "secretstorage", "o_nofollow", "dir_fd", "uvx") if word in source]


def test_unexpected_error_reports_exception_class(fake_genome_sync, monkeypatch):
    def fail(_args):
        raise RuntimeError("test error")

    monkeypatch.setitem(cli.COMMANDS, "doctor", fail)
    result = run_cli(fake_genome_sync, "doctor")
    assert result.returncode == 1 and "unexpected RuntimeError: test error" in result.stderr
    assert "Traceback" not in result.stderr
