"""Build and unpack-test the Apple silicon installer locally. Signing requires explicit identities."""

import argparse
import hashlib
import os
import platform
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PYTHON = "3.13.15"
STDLIB = "lib/python3.13"
BIN = "usr/local/bin/genome-sync"
LIB = "Library/GenomeSync"
SYSTEM_PATH = "/usr/bin:/bin:/usr/sbin:/sbin"


def run(*args, **kwargs):
    return subprocess.run(args, cwd=ROOT, check=True, **kwargs)


def launcher(path, command):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "#!/bin/sh\nset -eu\n"
        f"export PATH={SYSTEM_PATH} PYTHONNOUSERSITE=1 PYTHONSAFEPATH=1 PYTHONDONTWRITEBYTECODE=1\n"
        "unset BASH_ENV ENV PYTHONPATH PYTHONHOME PYTHONUSERBASE PYTHONSTARTUP PYTHONINSPECT\n"
        'here="$(cd -P "$(dirname "$0")" && pwd)"\n'
        f'exec {command} "$@"\n'
    )
    path.chmod(0o755)


def stage(work, revision, host):
    payload = work / "root"
    runtime = payload / LIB / revision
    python = runtime / "bin/python3"
    python.parent.mkdir(parents=True)
    base = Path(sys.base_prefix)
    if base.name != f"cpython-{PYTHON}-macos-aarch64-none" or platform.python_version() != PYTHON:
        raise SystemExit(f"Use the managed uv CPython {PYTHON} for macOS arm64.")
    shutil.copy2(base / "bin/python3", python)
    shutil.copytree(base / STDLIB, runtime / STDLIB,
                    ignore=shutil.ignore_patterns("site-packages", "__pycache__", "*.pyc", "_tkinter*.so"))
    clean = work / "venv"
    run("uv", "sync", "--offline", "--locked", "--no-dev", "--no-editable", "--python", sys.executable,
        env={**os.environ, "UV_PROJECT_ENVIRONMENT": str(clean)})
    site = runtime / STDLIB / "site-packages"
    shutil.copytree(clean / STDLIB / "site-packages", site,
                    ignore=shutil.ignore_patterns("__pycache__", "*.pyc", "direct_url.json", "_virtualenv.*"))
    module = site / "genome_sync"
    (module / "activation-host").write_text(host + "\n")
    (module / "revision").write_text(revision + "\n")
    launcher(payload / BIN, f'"$here/../../../{LIB}/{revision}/bin/python3" -I -c '
             "'from genome_sync.cli import main; main()'")
    launcher(runtime / "bin/b2", '"$here/python3" -I -m b2._internal.b2v4')
    return payload, runtime


def smoke(work, archive, revision, host):
    expanded = work / "unpacked"
    run("/usr/sbin/pkgutil", "--expand-full", archive, expanded)
    root = expanded / "Payload"
    runtime = root / LIB / revision
    home = work / "home"
    home.mkdir()
    env = {"HOME": str(home), "PATH": SYSTEM_PATH, "GENOME_SYNC_ACTIVATION_HOST": "wrong.invalid"}

    def check(expected, *args):
        output = run(*args, env=env, capture_output=True, text=True).stdout
        if expected not in output:
            raise SystemExit(f"Unexpected smoke output for {args[0]}")

    check(revision, root / BIN, "--version")
    check("genome-sync activate", root / BIN, "--help")
    check("Read one SELECT", root / BIN, "query", "--help")
    check("version 4.7.1 ", runtime / "bin/b2", "version")
    check(host, runtime / "bin/python3", "-I", "-c",
          "import duckdb, pysam, keyring, backports.zstd, genome_sync.reader; "
          "from genome_sync.enrollment import activation_host; print(activation_host())")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", help="HTTPS hostname, required for a signed build")
    parser.add_argument("--application", help="Developer ID Application identity")
    parser.add_argument("--installer", help="Developer ID Installer identity")
    args = parser.parse_args()
    if sys.platform != "darwin" or platform.machine() != "arm64":
        parser.error("Requires Apple silicon macOS.")
    signing = any((args.application, args.installer, args.host))
    if signing and not (args.application and args.installer and args.host
                        and re.fullmatch(r"[a-z0-9.-]+\.[a-z]{2,}", args.host)
                        and not args.host.endswith(".invalid")):
        parser.error("Supply both signing identities and the production HTTPS hostname together.")
    if signing and run("git", "status", "--porcelain", capture_output=True).stdout:
        parser.error("Signing requires a clean checkout.")
    commit = run("git", "rev-parse", "HEAD", capture_output=True, text=True).stdout.strip()
    revision = commit if signing else f"rehearsal-{commit}"
    host = args.host or "activate.invalid"
    version = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["version"]
    target = ROOT / "dist" / f"genome-sync-{version}-{revision}-arm64.pkg"
    target.parent.mkdir(exist_ok=True)
    if signing and target.exists():
        parser.error("A signed build for this revision already exists.")
    with tempfile.TemporaryDirectory(dir=target.parent) as folder:
        work = Path(folder)
        payload, runtime = stage(work, revision, host)
        options = []
        if signing:
            for path in [*runtime.rglob("*.dylib"), *runtime.rglob("*.so"), runtime / "bin/python3"]:
                run("/usr/bin/codesign", "--force", "--timestamp", "--options", "runtime",
                    "--sign", args.application, path)
            options = ["--sign", args.installer, "--timestamp"]
        archive = work / target.name
        run("/usr/bin/pkgbuild", "--root", payload, "--identifier", "org.synthoria.genome-sync",
            "--version", version, "--install-location", "/", *options, archive)
        smoke(work, archive, revision, host)
        archive.replace(target)
    print("SHA-256", hashlib.sha256(target.read_bytes()).hexdigest(), target)
    print("Notarization and stapling still required." if signing else "Unsigned rehearsal only. Do not distribute.")


if __name__ == "__main__":
    main()
