"""The `genome-sync` command. Release packages are self-contained; source installs follow `released`."""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
from collections.abc import Callable
from dataclasses import replace
from importlib import metadata
from pathlib import Path
from typing import NoReturn

from . import config, storage, store
from .storage import Refused, advice, require

# Donors track `released`, never `main`. `main` is a candidate branch: a commit only
# reaches a donor once `just donor-client-release` (in the genomics repo) has run both
# this package's suite and the producer-consumer contract suite against it.
# Rollback is `git branch -f released <good-sha>`, with no new code.
SOURCE = "git+https://github.com/markusstrasser/genome-sync@released"
DISABLE_VARIABLE = "GENOME_SYNC_NO_SELF_UPDATE"
DOWNLOAD_LIMIT_SECONDS = 600
START_LIMIT_SECONDS = 60
ENVIRONMENT_KEYS = ("B2_APPLICATION_KEY_ID", "B2_APPLICATION_KEY")
DONOR = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]*")

USAGE = """Synchronize, verify and query your genome data.

  genome-sync                       first setup, then download or update
  genome-sync activate              enter an invitation code at a hidden prompt
  genome-sync sync [options]        download and verify the current release ("pull" is the same)
  genome-sync status                show the saved setup and the local release
  genome-sync destination <folder>  use another existing folder; moves no files
  genome-sync local {verify,gc,status} <folder>
  genome-sync query <folder>        run one SELECT from standard input
  genome-sync doctor                check this computer without a network connection
  genome-sync --version

Add --help to a command for its options. Never put an invitation code in a command,
chat or log. Anyone with the code can activate until its deadline.

One-off or recovery run, which saves nothing:
  B2_APPLICATION_KEY_ID=... B2_APPLICATION_KEY=... genome-sync sync --dest <folder> <donor>
Without <donor>, the two variables replace the saved access for one run.
"""


def _is_development_checkout() -> bool:
    """True when imported from the source tree rather than an installed tool."""
    return (Path(__file__).resolve().parents[2] / "pyproject.toml").is_file()


def _refresh_from_source() -> bool:
    """Best-effort upgrade to the newest published client. True if it installed one. Never fatal."""
    if os.environ.get(DISABLE_VARIABLE):
        return False
    if _is_development_checkout():
        return False
    if storage.WINDOWS:  # Windows cannot replace a program while it runs.
        print(f"To update genome-sync on Windows, run: uv tool install --force {SOURCE}", file=sys.stderr)
        return False
    uv_executable = shutil.which("uv")
    if uv_executable is None:
        return False

    clean_env = {
        key: value
        for key, value in os.environ.items()
        if key not in ENVIRONMENT_KEYS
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
                return False
            if not starts(f"{stage}/bin/genome-sync"):
                print(
                    "The new version of genome-sync does not start. The installed version runs.",
                    file=sys.stderr,
                )
                return False
        ctrl_c = signal.signal(signal.SIGINT, signal.SIG_IGN)
        try:
            install(f"{SOURCE.rpartition('@')[0]}@{new}", "--offline", start_new_session=True)
        finally:
            signal.signal(signal.SIGINT, ctrl_c)
        return True
    except KeyboardInterrupt:
        print("The installed version runs.", file=sys.stderr)
    except (OSError, subprocess.SubprocessError, ValueError, LookupError):
        print("genome-sync could not update itself. The installed version runs.", file=sys.stderr)
    return False


def _local(arguments: list[str]) -> None:
    """Offline inspection and reclamation never refresh the tool or contact B2."""
    parser = argparse.ArgumentParser(prog="genome-sync local")
    commands = parser.add_subparsers(dest="operation", required=True)
    for name in ("verify", "gc", "status"):
        command = commands.add_parser(name)
        command.add_argument("destination", type=Path)
        if name == "gc":
            command.add_argument("--prune", action="store_true")
    args = parser.parse_args(arguments)
    root = args.destination.resolve()
    if args.operation == "verify":
        result = store.verify_local(root)
    elif args.operation == "gc":
        removed = []
        if storage.exists(store.state_dir(root)):  # Otherwise nothing here is ours. A lock would create it.
            with store.sync_lock(root):  # A running sync owns its staged results.
                removed = store.reclaim_generations(root, prune_retained=args.prune, partials=True)
        result = {"removed_generations": removed}
    else:
        result = store.load_local_state(root) or {"status": "UNINITIALIZED"}
    print(json.dumps(result, sort_keys=True))


def _query(arguments: list[str]) -> None:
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


def _is_wsl() -> bool:
    return sys.platform == "linux" and "microsoft" in os.uname().release.lower()


def _folder(text: str) -> Path:
    path = Path(text).expanduser().resolve()
    require(
        not (_is_wsl() and re.match(r"/mnt/[a-z](/|$)", str(path))),
        "choose a folder in your Linux home on WSL2, such as ~/Genome",
    )
    return path


def _owner(root: Path) -> str | None:
    state = store.load_local_state(root)
    return state["donor_id"] if state else None


def _environment_access() -> tuple[str, str] | None:
    key_id, application_key = (os.environ.get(name, "") for name in ENVIRONMENT_KEYS)
    require(bool(key_id) == bool(application_key), f"set both {' and '.join(ENVIRONMENT_KEYS)}, or neither")
    return (key_id, application_key) if key_id else None


def _redeem(code_stdin: bool):
    from .invites import InvalidCode, redeem, secret

    if code_stdin:
        return redeem(sys.stdin.readline())
    print("Keep your activation code private. Press Ctrl-C to cancel.", file=sys.stderr)
    while True:
        try:
            return redeem(secret("Activation code (hidden): "))
        except InvalidCode as exc:
            print(exc, file=sys.stderr)


def _activate(arguments: list[str]) -> None:
    """Redeem an invitation and save the scoped read-only access. Downloads nothing."""
    from http.client import HTTPException

    from .invites import verify_scope

    parser = argparse.ArgumentParser(prog="genome-sync activate", description=_activate.__doc__)
    parser.add_argument("-d", "--dest", type=_folder, metavar="FOLDER", help="where to keep your genome data")
    parser.add_argument("--code-stdin", action="store_true", help="read the code from standard input")
    args = parser.parse_args(arguments)

    try:
        previous = config.load()
    except Refused:
        previous = None  # Activation replaces an unreadable file.
    try:
        grant = _redeem(args.code_stdin)
        require(
            previous is None or previous.donor == grant.donor,
            f"this invitation is for another profile. {config.path()} is unchanged",
        )
        verify_scope(grant)
    except (OSError, HTTPException, ValueError, KeyError, TypeError) as exc:
        raise Refused(
            f"could not confirm access ({type(exc).__name__}). Check the connection and use the same code again"
        ) from exc
    if grant.pubkeys is None:
        store.resolve_pubkeys()  # A renewal keeps the enrolled keys. A first setup needs some.

    destination = args.dest
    if destination is None:
        downloads = Path.home() / "Downloads"
        suggested = previous.destination if previous else (downloads if downloads.is_dir() else Path.home()) / "Genome"
        answer = ""
        if sys.stdin.isatty() and not args.code_stdin:
            answer = input(f"Save your genome data where? [{suggested}] ").strip()
        destination = _folder(answer or str(suggested))
    require(_owner(destination) in (None, grant.donor), f"{destination} belongs to another donor")

    if grant.pubkeys is not None:
        store.save_enrolled_pubkeys(grant.pubkeys)
    config.save(
        config.Config(
            donor=grant.donor,
            destination=str(destination),
            key_id=grant.key_id,
            application_key=grant.application_key,
            only=previous.only if previous else "",
        )
    )
    print(f"Access saved in {config.path()} (private to your account).\nFolder: {destination}")
    print("Run genome-sync to download or update.")


def _sync(arguments: list[str]) -> None:
    """Download, verify and activate the current release."""
    parser = argparse.ArgumentParser(prog="genome-sync sync", description=_sync.__doc__)
    parser.add_argument("donor", nargs="?", help="delivery ID for a one-off run with keys from the environment")
    parser.add_argument("-d", "--dest", type=_folder, metavar="FOLDER", help="folder for a one-off run")
    sections = parser.add_mutually_exclusive_group()
    sections.add_argument("--only", choices=("results", "lab", "all"), help="sync one section in this run")
    sections.add_argument("--exclude", choices=("results", "lab"), help="skip one section in this run")
    parser.add_argument(
        "--prune", action="store_true", help="delete original reads that left the release, instead of keeping _retained/"
    )
    parser.add_argument("--jobs", type=int, choices=range(1, 17), default=4, metavar="1..16", help="files at a time")
    parser.add_argument("-y", "--yes", action="store_true", help="do not ask")
    parser.add_argument("-n", "--dry-run", action="store_true", help="show what would change, then stop")
    args = parser.parse_args(arguments)

    # A folder that this version cannot move on may need the next version, so update first.
    packaged = Path(__file__).with_name("revision").is_file()
    if not packaged and not args.dry_run and _refresh_from_source():
        os.environ[DISABLE_VARIABLE] = "1"
        os.execv(sys.executable, [sys.executable, "-P", "-m", "genome_sync", "sync", *arguments])

    from . import sync, transaction

    access = _environment_access()
    saved = None
    if args.donor:
        require(access, f"a one-off run needs {' and '.join(ENVIRONMENT_KEYS)}. For commands see genome-sync --help")
        require(DONOR.fullmatch(args.donor), "invalid delivery ID")
        donor, root = args.donor, args.dest or _folder(f"{args.donor}-genome")
    else:
        require(args.dest is None, "use genome-sync destination <folder> to change the saved folder")
        saved = config.load()
        if saved is None and access is None and sync.interactive():
            _activate([])
            saved = config.load()
        require(saved, "not set up yet. Run genome-sync activate")
        assert saved is not None
        access = access or (saved.key_id, saved.application_key)
        require(all(access), "no saved access. Run genome-sync activate with a fresh invitation")
        donor, root = saved.donor, _folder(saved.destination)
    assert access is not None

    if args.only:
        only = "" if args.only == "all" else args.only
    elif args.exclude:
        only = "lab" if args.exclude == "results" else "results"
    else:
        only = saved.only if saved else ""
    options = sync.Options(
        donor=donor,
        root=root,
        only=only,
        prune=args.prune,
        jobs=args.jobs,
        yes=args.yes,
        dry_run=args.dry_run,
        choose=only == "",
    )
    with transaction.trap_termination():
        status, chosen = sync.run(options, *access)
    if saved and options.choose and status == "ACTIVE" and chosen != saved.only and sync.interactive():
        config.save(replace(saved, only=chosen))


def _status(arguments: list[str]) -> None:
    """Show the saved setup and the local release."""
    argparse.ArgumentParser(prog="genome-sync status", description=_status.__doc__).parse_args(arguments)
    saved = config.load()
    require(saved, "not set up yet. Run genome-sync activate")
    assert saved is not None
    state = store.load_local_state(Path(saved.destination).resolve()) or {}
    for name, value in (
        ("config", config.path()),
        ("donor", saved.donor),
        ("destination", saved.destination),
        ("selection", saved.only or "results and lab"),
        ("access", "saved" if saved.key_id and saved.application_key else "missing"),
        ("release", state.get("status", "not downloaded")),
        ("generation", state.get("active_generation") or "none"),
        ("last_checked", state.get("checked_at", "never")),
    ):
        print(f"{name}={value}")


def _destination(arguments: list[str]) -> None:
    """Change the saved folder. Moves no files."""
    parser = argparse.ArgumentParser(prog="genome-sync destination", description=_destination.__doc__)
    parser.add_argument("folder", type=_folder)
    folder = parser.parse_args(arguments).folder
    saved = config.load()
    require(saved, "not set up yet. Run genome-sync activate")
    assert saved is not None
    require(folder.is_dir(), f"{folder} does not exist. Move or create the folder first")
    require(_owner(folder) in (None, saved.donor), f"{folder} belongs to another donor")
    config.save(replace(saved, destination=str(folder)))
    print(f"Folder changed from {saved.destination} to {folder}. No files were moved.")


def _doctor(arguments: list[str]) -> None:
    """Check the configuration, the folder and DuckDB. Uses no network."""
    argparse.ArgumentParser(prog="genome-sync doctor", description=_doctor.__doc__).parse_args(arguments)

    def writable(folder: Path) -> str:
        parent = next(p for p in (folder, *folder.parents) if p.exists())
        require(parent.is_dir() and os.access(parent, os.W_OK | os.X_OK), f"cannot write to {parent}")
        return str(folder)

    def setup() -> str:
        saved = config.load()
        writable(config.folder())
        return f"{config.path()} ({'activated' if saved else 'not activated yet'})"

    def folder() -> str:
        saved = config.load()
        return writable(Path(saved.destination).resolve()) if saved else "chosen at activation"

    def database() -> str:
        from .query import _connect_scratch

        with _connect_scratch() as db:
            version, answer = db.execute("SELECT version(), 40 + 2").fetchone()
        require(answer == 42, "wrong answer from DuckDB")
        return f"DuckDB {version}"

    def download() -> str:
        import b2sdk

        return f"b2sdk {b2sdk.__version__}"

    failed = False
    for name, check in (("config", setup), ("folder", folder), ("database", database), ("download", download)):
        try:
            print(f"ok      {name}: {check()}")
        except Exception as exc:  # noqa: BLE001 — report every check.
            failed = True
            print(f"FAILED  {name}: {exc}")
    if failed:
        raise SystemExit(1)


def _invite(arguments: list[str]) -> None:
    from .invites import operator

    operator(arguments)


COMMANDS: dict[str, Callable[[list[str]], None]] = {
    "activate": _activate,
    "sync": _sync,
    "pull": _sync,
    "status": _status,
    "destination": _destination,
    "local": _local,
    "query": _query,
    "doctor": _doctor,
    "invite": _invite,
}


def _stop(message: str, code: int) -> NoReturn:
    print(f"genome-sync: {message}", file=sys.stderr)
    sync = sys.modules.get("genome_sync.sync")
    if sync is not None and sync.downloads_running():
        # Python would wait for the abandoned B2 threads, which can take hours.
        sys.stdout.flush()
        sys.stderr.flush()
        os._exit(code)
    raise SystemExit(code)


def main(argv: list[str] | None = None) -> None:
    arguments = list(sys.argv[1:] if argv is None else argv)
    if sys.platform in {"cygwin", "msys"}:
        sys.exit("Use Python for Windows, or Ubuntu on WSL2. Cygwin and MSYS Python are unsupported.")
    if _is_wsl() and "wsl2" not in os.uname().release.lower():
        sys.exit("Use Ubuntu on WSL2. WSL1 is unsupported.")
    if arguments[:1] in (["-h"], ["--help"], ["help"]):
        print(USAGE, end="")
        return
    if arguments[:1] == ["--version"]:
        revision = Path(__file__).with_name("revision")
        source = revision.read_text().strip() if revision.is_file() else "source installation"
        print("genome-sync", metadata.version("genome-sync"), source)
        print("Releases https://github.com/markusstrasser/genome-sync/releases")
        return
    command = COMMANDS[arguments.pop(0)] if arguments and arguments[0] in COMMANDS else _sync
    try:
        command(arguments)
    except PermissionError as exc:
        hint = " On macOS, allow your terminal in System Settings > Privacy & Security > Files and Folders."
        _stop(f"{exc}.{hint if sys.platform == 'darwin' else advice(exc)}", 1)
    except (Refused, OSError) as exc:
        _stop(str(exc), 1)
    except (KeyboardInterrupt, EOFError):
        _stop("stopped. Run genome-sync to continue.", 130)
    except SystemExit as exc:
        if isinstance(exc.code, int) and exc.code > 128:
            _stop("stopped by a signal. Run genome-sync to continue.", exc.code)
        raise
    except Exception as exc:  # noqa: BLE001 — a donor gets one line, and abandoned downloads must not block the exit.
        _stop(f"unexpected {type(exc).__name__}: {exc}", 1)
