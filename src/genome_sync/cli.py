"""Release packages are self-contained. Source installs follow the released ref."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
from importlib import metadata, resources
from pathlib import Path
from typing import NoReturn

# Donors track `released`, never `main`. `main` is a candidate branch: a commit only
# reaches a donor once `just donor-client-release` (in the genomics repo) has run both
# this package's suite and the producer-consumer contract suite against it.
# Rollback is `git branch -f released <good-sha>`, with no new code.
SOURCE = "git+https://github.com/markusstrasser/genome-sync@released"
DISABLE_VARIABLE = "GENOME_SYNC_NO_SELF_UPDATE"
# The engine's embedded Python runs on this interpreter: the one uv resolved for the
# package (requires-python >= 3.12). Without it the engine falls back to the donor's
# first `python3`, which on stock macOS is 3.9 and broke repeat syncs (2026-10-14).
INTERPRETER_VARIABLE = "GENOME_SYNC_PYTHON"
DOWNLOAD_LIMIT_SECONDS = 600
START_LIMIT_SECONDS = 60


def _is_development_checkout() -> bool:
    """True when imported from the source tree rather than an installed tool."""
    return (Path(__file__).resolve().parents[2] / "pyproject.toml").is_file()


def _refresh_from_source() -> None:
    """Best-effort upgrade to the newest published client. Never fatal."""
    if os.environ.get(DISABLE_VARIABLE):
        return
    if _is_development_checkout():
        return
    uv_executable = shutil.which("uv")
    if uv_executable is None:
        return

    clean_env = {
        key: value
        for key, value in os.environ.items()
        if key not in {"B2_APPLICATION_KEY", "B2_APPLICATION_KEY_ID"}
    }

    def install(
        source: str,
        *options: str,
        place: dict[str, str] | None = None,
        timeout: int | None = None,
        start_new_session: bool = False,
    ) -> None:
        command = [uv_executable, "tool", "install", "--force", "--quiet", *options, source]
        subprocess.run(
            command,
            env={**clean_env, **(place or {})},
            capture_output=True,
            check=True,
            timeout=timeout,
            start_new_session=start_new_session,
        )

    def commit(record: str | None) -> str | None:
        return json.loads(record)["vcs_info"]["commit_id"] if record else None

    def starts(command: str) -> bool:
        try:
            environment = {**clean_env, DISABLE_VARIABLE: "1"}
            return not subprocess.run(
                [command, "--help"],
                check=False,
                env=environment,
                timeout=START_LIMIT_SECONDS,
                capture_output=True,
            ).returncode
        except (OSError, subprocess.SubprocessError):
            return False

    print(
        "Checking for a new version of genome-sync and downloading it if there is one. "
        "Ctrl-C goes on with the installed one.",
        file=sys.stderr,
        flush=True,
    )
    try:
        with tempfile.TemporaryDirectory(prefix="genome-sync-", ignore_cleanup_errors=True) as stage:
            install(
                SOURCE,
                timeout=DOWNLOAD_LIMIT_SECONDS,
                place={"UV_TOOL_DIR": f"{stage}/tools", "UV_TOOL_BIN_DIR": f"{stage}/bin"},
            )
            [record] = Path(stage).glob(
                "tools/genome-sync/lib/python*/site-packages/genome_sync-*.dist-info/direct_url.json"
            )
            new = commit(record.read_text())
            if new == commit(metadata.distribution("genome-sync").read_text("direct_url.json")):
                return
            if not starts(f"{stage}/bin/genome-sync"):
                print(
                    "The new version of genome-sync does not start. The installed version runs.",
                    file=sys.stderr,
                )
                return
        ctrl_c = signal.signal(signal.SIGINT, signal.SIG_IGN)
        try:
            install(f"{SOURCE.rpartition('@')[0]}@{new}", "--offline", start_new_session=True)
        finally:
            signal.signal(signal.SIGINT, ctrl_c)
    except KeyboardInterrupt:
        print("The installed version runs.", file=sys.stderr)
    except (OSError, subprocess.SubprocessError, ValueError, LookupError):
        print("genome-sync could not update itself. The installed version runs.", file=sys.stderr)


def _local(arguments: list[str]) -> NoReturn:
    """Offline inspection and reclamation never refresh the tool or contact B2."""
    from .store import load_local_state, reclaim_generations, verify_local

    parser = argparse.ArgumentParser(prog="genome-sync local")
    commands = parser.add_subparsers(dest="operation", required=True)
    for name in ("verify", "gc", "status"):
        command = commands.add_parser(name)
        command.add_argument("destination", type=Path)
        if name == "gc":
            command.add_argument("--prune", action="store_true")
    args = parser.parse_args(arguments)
    try:
        if args.operation == "verify":
            print(json.dumps(verify_local(args.destination), sort_keys=True))
        elif args.operation == "gc":
            removed = reclaim_generations(args.destination, prune_retained=args.prune)
            print(json.dumps({"removed_generations": removed}, sort_keys=True))
        else:
            state = load_local_state(args.destination.resolve())
            print(json.dumps(state or {"status": "UNINITIALIZED"}, sort_keys=True))
    except (OSError, RuntimeError, KeyError, TypeError, ValueError, ImportError) as exc:
        parser.exit(1, f"genome-sync: {exc}\n")
    raise SystemExit(0)


def _query(arguments: list[str]) -> NoReturn:
    """Stateless read-only SQL query over active genome.duckdb.

    Exit codes:
      0: Verified query succeeded.
      2: SQL syntax/binder/catalog/value error (folder verification is intact).
      3: Cryptographic, anti-rollback, integrity, or withdrawal hold.
    """
    from .query import QueryWithheld, SQLQueryError, run_query

    parser = argparse.ArgumentParser(
        prog="genome-sync query",
        description="Read one SELECT from stdin against verified genome.duckdb.",
    )
    parser.add_argument("destination", type=Path)
    parser.add_argument(
        "--allow-dir",
        dest="allowed_dirs",
        action="append",
        default=[],
        metavar="DIR",
        help="permit read-only CSV/Parquet access inside local donor directory DIR",
    )
    parser.add_argument(
        "--max-age-hours",
        dest="max_age_hours",
        type=float,
        default=None,
        metavar="HOURS",
        help="refuse offline query if local sync checked_at is older than HOURS",
    )
    parser.add_argument(
        "--strict-open",
        action="store_true",
        help="run full whole-file SHA-256, signed-table digest, and EXPLAIN verification before querying",
    )
    args = parser.parse_args(arguments)

    try:
        sql = sys.stdin.read()
        result = run_query(
            args.destination,
            sql,
            allowed_directories=args.allowed_dirs,
            max_age_hours=args.max_age_hours,
            strict_open=args.strict_open,
        )
        if result.freshness.get("offline"):
            print(
                f"genome-sync: offline query (last synced {result.freshness['checked_at']}; "
                "run 'genome-sync sync --only results' to check remote withdrawals).",
                file=sys.stderr,
                flush=True,
            )
        payload = json.dumps(
            {"freshness": result.freshness, "rows": result.rows},
            default=str,
            allow_nan=False,
        )
        print(payload, flush=True)
    except SQLQueryError as exc:
        parser.exit(2, f"genome-sync: {exc}\n")
    except QueryWithheld as exc:
        parser.exit(
            3,
            f"genome-sync: QUERY WITHHELD ({exc}). Run genome-sync sync --only results before citing.\n",
        )
    except Exception:  # noqa: BLE001 — never leak SQL result values or paths via CLI tracebacks.
        parser.exit(
            3,
            "genome-sync: QUERY WITHHELD (verification error). Run genome-sync sync --only results before citing.\n",
        )
    raise SystemExit(0)


def main() -> NoReturn:
    """Refresh the client, then replace this process with Bash running it."""
    if sys.platform in {"win32", "cygwin", "msys"}:
        sys.exit("Use the Linux package inside Ubuntu on WSL2. Native Windows is unsupported.")
    if sys.platform == "linux":
        kernel = os.uname().release.lower()
        if "microsoft" in kernel and "wsl2" not in kernel:
            sys.exit("Use Ubuntu on WSL2. WSL1 is unsupported.")
    if sys.argv[1:2] == ["--unlock"]:
        if sys.platform != "linux":
            sys.exit("--unlock is for Linux and WSL2.")
        if not shutil.which("dbus-run-session") or not shutil.which("gnome-keyring-daemon"):
            sys.exit("Install dbus-daemon and gnome-keyring in Linux to use --unlock.")
        os.execvp(
            "dbus-run-session",
            [
                "dbus-run-session",
                "--",
                sys.executable,
                "-I",
                "-m",
                "genome_sync.keyring_session",
                *sys.argv[2:],
            ],
        )
    if sys.argv[1:2] == ["doctor"]:
        if len(sys.argv) != 2:
            sys.exit("Usage: genome-sync doctor")
        from .enrollment import doctor

        doctor()
        raise SystemExit(0)
    if sys.argv[1:2] == ["invite"]:
        from .invites import operator

        operator(sys.argv[2:])
        raise SystemExit(0)
    if sys.argv[1:2] == ["--version"]:
        version = metadata.version("genome-sync")
        revision = Path(__file__).with_name("revision")
        print("genome-sync", version, revision.read_text().strip() if revision.is_file() else "source installation")
        print("Releases https://github.com/markusstrasser/genome-sync/releases")
        raise SystemExit(0)
    if sys.argv[1:2] == ["local"]:
        _local(sys.argv[2:])
    if sys.argv[1:2] == ["query"]:
        _query(sys.argv[2:])
    bash = shutil.which("bash")
    if bash is None:
        print("error: genome-sync requires Bash", file=sys.stderr)
        raise SystemExit(127)

    arguments = sys.argv[1:]
    packaged = Path(__file__).with_name("revision").is_file()
    if not packaged and not any(
        argument in {"-h", "--help", "-n", "--dry-run", "activate", "resume-results"}
        for argument in arguments
    ):
        _refresh_from_source()

    bundled_script = resources.files("genome_sync").joinpath("download-genome.sh")
    with resources.as_file(bundled_script) as script_path:
        if not script_path.is_file():
            print(f"error: bundled client is missing: {script_path}", file=sys.stderr)
            raise SystemExit(127)
        os.environ[INTERPRETER_VARIABLE] = sys.executable
        os.execv(bash, [bash, str(script_path), *arguments])

    raise AssertionError("os.execv returned unexpectedly")
