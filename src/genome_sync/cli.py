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
# this package's suite and the producer-consumer contract suite against it. That gate
# exists because a commit can pass this repository's tests and still be wrong — the
# 2026-08-06 prefetch change leaked b2 processes and only the contract suite caught it.
# Rollback is `git branch -f released <good-sha>`, with no new code.
SOURCE = "git+https://github.com/markusstrasser/genome-sync@released"
DISABLE_VARIABLE = "GENOME_SYNC_NO_SELF_UPDATE"
# The engine's embedded Python runs on this interpreter: the one uv resolved for the
# package (requires-python >= 3.12). Without it the engine falls back to the donor's
# first `python3`, which on stock macOS is 3.9 and broke repeat syncs (2026-10-14).
INTERPRETER_VARIABLE = "GENOME_SYNC_PYTHON"
# A stopped download is harmless, so a slow line gets time. A new version must start faster.
DOWNLOAD_LIMIT_SECONDS = 600
START_LIMIT_SECONDS = 60


def _is_development_checkout() -> bool:
    """True when imported from the source tree rather than an installed tool.

    An installed wheel lives at `<env>/lib/pythonX.Y/site-packages/genome_sync/`,
    whose grandparent holds no `pyproject.toml`. The `src/genome_sync/` checkout's
    grandparent is the repository root, which does. Refreshing from there would
    install the published client over a developer's working copy.
    """

    return (Path(__file__).resolve().parents[2] / "pyproject.toml").is_file()


def _refresh_from_source() -> None:
    """Best-effort upgrade to the newest published client.

    Every failure mode here is non-fatal by design: no `uv`, no network, a GitHub
    outage, a timeout, or a broken publish must not stop a donor from syncing the
    client they already have. uv removes the installed command before it downloads
    the new one, so a slow line could leave no command at all. Every download
    therefore goes to a separate place, and Ctrl-C there goes on with the installed
    client. The switch happens only for a new commit whose command starts there. It
    needs no network, has no time limit and does not hear Ctrl-C. A version that
    starts can update itself again, so a later repair still arrives.
    """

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

    print("Checking for a new version of genome-sync and downloading it if there is one. "
          "Ctrl-C goes on with the installed one.", file=sys.stderr, flush=True)
    try:
        with tempfile.TemporaryDirectory(prefix="genome-sync-", ignore_cleanup_errors=True) as stage:
            install(SOURCE, timeout=DOWNLOAD_LIMIT_SECONDS, place={"UV_TOOL_DIR": f"{stage}/tools", "UV_TOOL_BIN_DIR": f"{stage}/bin"})
            [record] = Path(stage).glob("tools/genome-sync/lib/python*/site-packages/genome_sync-*.dist-info/direct_url.json")
            new = commit(record.read_text())
            if new == commit(metadata.distribution("genome-sync").read_text("direct_url.json")):
                return
            if not starts(f"{stage}/bin/genome-sync"):
                print("The new version of genome-sync does not start. The installed version runs.", file=sys.stderr)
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
    """Offline inspection and repair never refresh the tool or contact B2."""
    from .activation import collect, rebind, recover
    from .reader import verify

    parser = argparse.ArgumentParser(prog="genome-sync local")
    commands = parser.add_subparsers(dest="operation", required=True)
    for name in ("verify", "recover", "rebind", "collect"):
        command = commands.add_parser(name)
        command.add_argument("destination", type=Path)
        if name == "verify":
            command.add_argument("assay")
        if name == "collect":
            command.add_argument("--prune", action="store_true")
    args = parser.parse_args(arguments)
    try:
        if args.operation == "verify":
            print(json.dumps(verify(args.destination, args.assay), sort_keys=True))
        elif args.operation == "collect":
            for folder in collect(args.destination, prune=args.prune):
                print(f"Leased generation kept at {folder}")
        elif args.operation == "recover":
            recover(args.destination)
        else:
            rebind(args.destination)
    except (OSError, RuntimeError, KeyError, TypeError, ValueError, ImportError) as exc:
        parser.exit(1, f"genome-sync: {exc}\n")
    raise SystemExit(0)


def _query(arguments: list[str]) -> NoReturn:
    """Read the SQL locally. No query, paths or result values go to the publisher."""
    from .journal import PlanWithdrawn
    from .reader import (
        CATALOG,
        DB,
        InternalReaderError,
        InvalidSQL,
        NotCombined,
        PairedReader,
        Reader,
    )
    from .storage import COMBINED
    from .updates import DeliveryError

    parser = argparse.ArgumentParser(prog="genome-sync query", description="Read one SELECT from stdin.")
    parser.add_argument("destination", type=Path)
    parser.add_argument("assay", help="assay ID, short-read ID with --hifi, or combined for the one answer from both assays")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--catalog", action="store_true", help="use the unsigned evidence catalog")
    mode.add_argument("--hifi", help="join the matching HiFi assay")
    args = parser.parse_args(arguments)
    if not args.assay or not args.assay.strip():
        parser.error("assay requires a nonempty assay ID")
    if args.assay == COMBINED and (args.catalog or args.hifi is not None):
        parser.error("combined takes neither --catalog nor --hifi")
    if args.hifi is not None and not args.hifi.strip():
        parser.error("--hifi requires a nonempty assay ID")

    # Serialize first, stage cursor bytes on disk, emit stdout while still holding the
    # exclusive visibility lock, and commit the cursor rename only after stdout succeeds.
    def serialize(rows, freshness):
        return json.dumps({"freshness": freshness, "rows": rows}, default=str, allow_nan=False)

    def emit(payload):
        print(payload, flush=True)

    try:
        sql = sys.stdin.read()
        reader = (
            PairedReader(args.destination, sr=args.assay, hifi=args.hifi)
            if args.hifi is not None
            else Reader(args.destination, args.assay, database=CATALOG if args.catalog else DB)
        )
        with reader:
            reader._query(sql, None, serialize, emit=emit)
    except DeliveryError as exc:
        parser.exit(1, f"genome-sync: {exc}.\n")
    except InvalidSQL as exc:
        parser.exit(1, f"genome-sync: {exc}. No local data was disclosed.\n")
    except InternalReaderError:
        parser.exit(1, "genome-sync: query withheld (internal reader error).\n")
    except (PlanWithdrawn, NotCombined) as exc:
        parser.exit(1, f"genome-sync: query withheld. {exc}\n")
    except Exception:  # noqa: BLE001 — never leak SQL result values or paths via CLI tracebacks.
        parser.exit(1, "genome-sync: query withheld. Check sync and local verification.\n")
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
        os.execvp("dbus-run-session", [
            "dbus-run-session", "--", sys.executable, "-I", "-m", "genome_sync.keyring_session", *sys.argv[2:]
        ])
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

    # `--help` stays instant, and the refresh cannot mask a usage error.
    arguments = sys.argv[1:]
    # Packaged installations never replace their code with a floating git checkout.
    packaged = Path(__file__).with_name("revision").is_file()
    if not packaged and not any(argument in {"-h", "--help", "-n", "--dry-run", "activate", "resume-results"} for argument in arguments):
        _refresh_from_source()

    # Resolved after the refresh so the exec picks up replaced bytes. A refresh
    # that changes this file takes effect now; one that changes the Python
    # wrapper takes effect on the next invocation.
    bundled_script = resources.files("genome_sync").joinpath("download-genome.sh")
    with resources.as_file(bundled_script) as script_path:
        if not script_path.is_file():
            print(f"error: bundled client is missing: {script_path}", file=sys.stderr)
            raise SystemExit(127)
        os.environ[INTERPRETER_VARIABLE] = sys.executable
        os.execv(bash, [bash, str(script_path), *arguments])

    raise AssertionError("os.execv returned unexpectedly")
