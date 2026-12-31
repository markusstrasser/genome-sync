"""Build and unpack-test an Apple silicon installer or a portable Linux archive."""

import argparse
import hashlib
import json
import os
import platform
import shutil
import subprocess
import sys
import tarfile
import tempfile
import tomllib
from pathlib import Path

from genome_sync import store, wire

ROOT = Path(__file__).resolve().parents[1]
PYTHON = "3.13.15"
STDLIB = "lib/python3.13"
SYSTEM_PATH = "/usr/bin:/bin:/usr/sbin:/sbin"
MAC = sys.platform == "darwin"
ARCH = platform.machine()
BIN = "usr/local/bin/genome-sync" if MAC else "genome-sync/bin/genome-sync"


def runtime_path(revision):
    return Path("Library/GenomeSync", revision) if MAC else Path("genome-sync")


def run(*args, **kwargs):
    return subprocess.run(args, cwd=ROOT, check=True, **kwargs)


def launcher(path, command):
    location = '"$0"' if MAC else '"$(readlink -f -- "$0")"'
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "#!/bin/sh\nset -eu\n"
        f"export PATH={SYSTEM_PATH} PYTHONNOUSERSITE=1 PYTHONSAFEPATH=1 PYTHONDONTWRITEBYTECODE=1\n"
        "unset BASH_ENV ENV PYTHONPATH PYTHONHOME PYTHONUSERBASE PYTHONSTARTUP PYTHONINSPECT\n"
        f'here="$(cd -P "$(dirname {location})" && pwd)"\n'
        f'exec {command} "$@"\n'
    )
    path.chmod(0o755)


def operator_keys(path):
    """The operator's public keys, {key_id: hex}, exactly as the client checks them."""
    try:
        keys = json.loads(path.read_bytes())
        wire.validate_pubkeys(keys)
    except (OSError, ValueError, wire.Refused) as exc:
        raise SystemExit(f"--pubkeys {path}: {exc}") from None
    return keys


def stage(work, revision, pubkeys=None):
    if pubkeys is not None:
        wire.validate_pubkeys(pubkeys)
    payload = work / "root"
    runtime = payload / runtime_path(revision)
    python = runtime / "bin/python3"
    python.parent.mkdir(parents=True)
    base = Path(sys.base_prefix)
    target = "macos-aarch64-none" if MAC else f"linux-{ARCH}-gnu"
    if base.name != f"cpython-{PYTHON}-{target}" or platform.python_version() != PYTHON:
        raise SystemExit(f"Use uv's managed cpython-{PYTHON}-{target}.")
    shutil.copy2(base / "bin/python3", python)
    shutil.copytree(base / STDLIB, runtime / STDLIB,
                    ignore=shutil.ignore_patterns("site-packages", "__pycache__", "*.pyc", "_tkinter*.so"))
    clean = work / "venv"
    run("uv", "sync", "--offline", "--locked", "--no-dev", "--no-editable", "--reinstall-package", "genome-sync",
        "--python", sys.executable, env={**os.environ, "UV_PROJECT_ENVIRONMENT": str(clean)})
    site = runtime / STDLIB / "site-packages"
    shutil.copytree(clean / STDLIB / "site-packages", site,
                    ignore=shutil.ignore_patterns("__pycache__", "*.pyc", "direct_url.json", "_virtualenv.*"))
    module = site / "genome_sync"
    (module / "revision").write_text(revision + "\n")
    if pubkeys is not None:
        (module / store.OPERATOR_KEYS_FILE).write_text(json.dumps(pubkeys, sort_keys=True))
    interpreter = os.path.relpath(python, (payload / BIN).parent)
    launcher(payload / BIN, f'"$here/{interpreter}" -I -c '
             "'from genome_sync.cli import main; main()'")
    return payload, runtime


def smoke(work, archive, revision, pubkeys=None):
    expanded = work / "unpacked"
    if MAC:
        run("/usr/sbin/pkgutil", "--expand-full", archive, expanded)
        root = expanded / "Payload"
        command = root / BIN
    else:
        root = work / "New location"
        with tarfile.open(archive) as package:
            package.extractall(root, filter="data")
        command = work / "genome-sync"
        command.symlink_to(root / BIN)
    runtime = root / runtime_path(revision)
    home = work / "home"
    home.mkdir()
    env = {"HOME": str(home), "PATH": SYSTEM_PATH}

    def check(expected, *args):
        output = run(*args, env=env, capture_output=True, text=True).stdout
        if expected not in output:
            raise SystemExit(f"Unexpected smoke output for {args[0]}")

    check(revision, command, "--version")
    check("genome-sync activate", command, "--help")
    check("Read one SELECT", command, "query", "--help")
    check("ok      download: b2sdk 2.13.6", command, "doctor")
    check("--hours {24,72,120}", command, "invite", "--help")
    check("72", runtime / "bin/python3", "-I", "-c",
          "import duckdb, b2sdk.v3, backports.zstd, genome_sync.wire, genome_sync.sync, genome_sync.query; "
          "from genome_sync.invites import DEFAULT_HOURS; print(DEFAULT_HOURS)")
    if pubkeys:
        check(json.dumps(pubkeys, sort_keys=True), runtime / "bin/python3", "-I", "-c",
              "import json; from genome_sync import store; print(json.dumps(store.resolve_pubkeys(), sort_keys=True))")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--application", help="Developer ID Application identity")
    parser.add_argument("--installer", help="Developer ID Installer identity")
    parser.add_argument("--release", action="store_true", help="Linux archive for an immutable GitHub release")
    parser.add_argument("--pubkeys", type=Path, metavar="JSON",
                        help="operator public keys {key_id: hex} to pin in the package, required for a release")
    args = parser.parse_args()
    if not ((MAC and ARCH == "arm64") or (sys.platform == "linux" and ARCH in ("x86_64", "aarch64"))):
        parser.error("Requires Apple silicon macOS or GNU/Linux x86_64 or aarch64.")
    signing = bool(args.application or args.installer)
    if (signing and not MAC) or (args.release and MAC):
        parser.error("Use signing identities on macOS or --release on Linux.")
    if signing and not (args.application and args.installer):
        parser.error("Supply both signing identities together.")
    release = signing or args.release
    if release and not args.pubkeys:
        parser.error("Release builds require --pubkeys, or the client cannot verify any delivery.")
    pubkeys = operator_keys(args.pubkeys) if args.pubkeys else None
    if release and run("git", "status", "--porcelain", capture_output=True).stdout:
        parser.error("Release builds require a clean checkout.")
    commit = "local"
    if release or (ROOT / ".git").exists():
        commit = run("git", "rev-parse", "HEAD", capture_output=True, text=True).stdout.strip()
    revision = commit if release else f"rehearsal-{commit}"
    version = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["version"]
    suffix = "arm64.pkg" if MAC else f"linux-{ARCH}.tar.gz"
    target = ROOT / "dist" / f"genome-sync-{version}-{revision}-{suffix}"
    target.parent.mkdir(exist_ok=True)
    if release and target.exists():
        parser.error("A release build for this revision already exists.")
    with tempfile.TemporaryDirectory(dir=target.parent) as folder:
        work = Path(folder)
        payload, runtime = stage(work, revision, pubkeys)
        options = []
        if signing:
            for path in [*runtime.rglob("*.dylib"), *runtime.rglob("*.so"), runtime / "bin/python3"]:
                run("/usr/bin/codesign", "--force", "--timestamp", "--options", "runtime",
                    "--sign", args.application, path)
            options = ["--sign", args.installer, "--timestamp"]
        archive = work / target.name
        if MAC:
            run("/usr/bin/pkgbuild", "--root", payload, "--identifier", "org.synthoria.genome-sync",
                "--version", version, "--install-location", "/", *options, archive)
        else:
            with tarfile.open(archive, "w:gz", compresslevel=3) as package:
                package.add(runtime, arcname="genome-sync")
        smoke(work, archive, revision, pubkeys)
        archive.replace(target)
    print("SHA-256", hashlib.sha256(target.read_bytes()).hexdigest(), target)
    if signing:
        print("Notarization and stapling still required.")
    elif args.release:
        print("Verify the published asset against the immutable release before use.")
    else:
        print("Unsigned rehearsal only. Do not distribute.")


if __name__ == "__main__":
    main()
