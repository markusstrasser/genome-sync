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
  tests/test_invites.py tests/test_large_listing.py tests/test_cli.py tests/test_platforms.py \
  tests/test_updates.py::test_unattended_refresh_preserves_access_failure \
  tests/test_sync_integration.py::test_interactive_setup_and_sync_ask_only_for_sections \
  tests/test_sync_integration.py::test_repeated_setup_prefills_and_commits_only_after_confirmation \
  tests/test_sync_integration.py::test_first_setup_suggests_the_downloads_folder_else_home \
  tests/test_sync_integration.py::test_denied_destination_explains_itself_without_a_traceback \
  tests/test_sync_integration.py::test_first_setup_on_linux_follows_a_relocated_xdg_download_folder \
  tests/test_sync_integration.py::test_windows_shells_and_wsl1_stop_before_setup \
  tests/test_sync_integration.py::test_wsl2_prefers_linux_home_and_refuses_windows_mount
