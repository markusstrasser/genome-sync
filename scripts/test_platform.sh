#!/usr/bin/env bash
# Build only a rehearsal. After dependency preparation all inputs are synthetic.
set -euo pipefail
cd "$(dirname "$0")/.."
case "$(uname -s)-$(uname -m)" in
  Darwin-arm64) target=macos-aarch64-none ;;
  Linux-x86_64|Linux-aarch64) target="linux-$(uname -m)-gnu" ;;
  *) echo "Unsupported package target" >&2; exit 1 ;;
esac

if [[ "${1:-}" == wsl2 ]]; then
  grep -qi wsl2 /proc/sys/kernel/osrelease || { echo "A real WSL2 kernel is required" >&2; exit 1; }
  [[ "$PWD" == /home/* ]] || { echo "Use the Linux home directory" >&2; exit 1; }
fi
uv sync --locked --managed-python --python "cpython-3.13.15-$target"
export UV_OFFLINE=1
bash -n src/genome_sync/download-genome.sh
uv run --no-sync python3 scripts/build_package.py
# Exercise the shipped launcher wherever the system has GNOME Keyring. CI requires it.
if [[ "$target" == linux-* && ( -x /usr/bin/gnome-keyring-daemon || "${GITHUB_ACTIONS:-}" == true ) ]]; then
  revision=local
  if [[ -e .git ]]; then revision="$(git rev-parse HEAD)"; fi
  unpack="$(mktemp -d)"
  trap 'rm -rf -- "$unpack"' EXIT
  tar -xzf dist/genome-sync-*-rehearsal-"$revision"-linux-"$(uname -m)".tar.gz -C "$unpack"
  export GENOME_SYNC_TEST_PACKAGE="$unpack/genome-sync/bin/genome-sync"
fi
uv run --no-sync python3 -m pytest -o addopts= -q -n 3 --dist worksteal --tb=short --durations=5 \
  tests/test_delivery_wire_v1.py tests/test_flat_store_and_query.py \
  tests/test_invites.py tests/test_cli.py tests/test_platforms.py
