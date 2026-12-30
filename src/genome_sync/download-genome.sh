#!/usr/bin/env bash
# Secret-free, restartable downloader for one server-scoped donor prefix in B2.
# Every remote key and local path is fail-closed; downloads become visible only
# after a private-temp capture, size/hash validation, and atomic replacement.
set -uo pipefail

WSL=0
case "$(uname -s)" in
  MINGW*|MSYS*|CYGWIN*)
    echo "Use the Linux package inside Ubuntu on WSL2. Native Windows is unsupported." >&2
    exit 1 ;;
  Linux)
    case "$(uname -r)" in
      *[Ww][Ss][Ll]2*) WSL=1 ;;
      *[Mm]icrosoft*) echo "Use Ubuntu on WSL2. WSL1 is unsupported." >&2; exit 1 ;;
    esac ;;
esac

BUCKET="computational-genomics"
MANIFEST=".genome-sync/state.json"
B2_VERSION="4.7.1"
MAX_STREAMS_PER_FILE=8
KEYRING_VERSION="25.7.0"
KEYRING_SERVICE="org.synthoria.genome-sync.b2"
B2_RUN=(uvx --from "b2==${B2_VERSION}" b2)

unreachable() {
  exit 1
}

usage() {
  cat <<'EOF'
Explicitly synchronize your genome data.

USAGE:
  genome-sync             first download or update
  genome-sync activate    enter a time-limited code (interactive only)
  genome-sync doctor      check secure storage offline
  genome-sync --unlock [command]   unlock GNOME Keyring for one Linux/WSL2 run
  genome-sync --version

  First run: paste your code into the hidden prompt. All available data
  is selected. Choose a fresh private folder and review sizes before download.
  Anyone with the code can activate until the deadline.
  Never put the code in a command, email reply, chat or support log.

  genome-sync [sync] [options]
  genome-sync status
  genome-sync destination <directory>
  genome-sync local {verify,gc,status} --help
  genome-sync query --help

ONE-OFF / RECOVERY:
  B2_APPLICATION_KEY_ID=<keyID> B2_APPLICATION_KEY=<appKey> \
    genome-sync [options] <donor>

ARGUMENTS:
  donor          your registered donor id for setup or one-off sync

OPTIONS:
  -d, --dest DIR       setup destination (suggested: <donor>-genome in the
                       operating system's Downloads folder, else in your home
                       folder)
      --only WHICH     sync only one of: lab | results
      --exclude WHICH  skip one of: lab | results
      --prune          delete previously managed files that are absent from the
                       new active snapshot (default: keep them under _retained/)
      --jobs N         download up to N objects concurrently (default: 4,
                       range 1..16); verification and installation stay serial.
                       --jobs 1 is the fully serial path.
  -y, --yes            do not ask for confirmation
  -n, --dry-run        show what would change, then stop
  -h, --help           show this help

REMOTE LAYOUT (delivery-wire-v1):
  CURRENT.json                      signed donor control envelope
  g<N>-<sha12>/                     immutable signed generation & genome.duckdb
  labs/<sha16>/<file>               content-addressed original read blobs

LOCAL LAYOUT:
  START_HERE.md                     prescriptive guide (<2 KB)
  donor_report.txt                  current verified report (unlinked if withdrawn)
  EVIDENCE.md                       schema & evidence guide
  generations/g<N>-<sha12>/         read-only active generation (genome.duckdb)
  labs/<assay>/                     current verified original read files
  _retained/                        kept removed/damaged original lab reads
  .genome-sync/                     verbatim CURRENT.json, state.json, and locks

SETUP AND UPDATES:
  Operator setup with environment credentials: genome-sync setup [options] <donor>
  setup asks for results, lab, or both (default: both), validates the scoped
  B2 key, stores it in the operating system's secure credential service, and
  remembers the selection, donor, and destination. Later interactive runs show
  the saved choice and allow a one-run section override; a one-off run asks the
  same question with "both" as its default. The selected sections are downloaded
  whole. Noninteractive callers pass --only or --exclude.
  Downloads are differential.
  Retention is the default: a previously managed file that is absent from the
  new active snapshot keeps its bytes but is moved to `_retained/` and recorded
  in the manifest's `retained_files` map instead of `files`. A complete,
  validated sync makes the live tree mirror the active snapshot. Deleting
  retained files is a separate explicit choice — pass --prune when you want
  them removed. A later snapshot that re-adds a retained file restores it from `_retained/` without
  re-downloading.
  `genome-sync destination <directory>` changes only the saved destination. It
  uses the existing secure credential store entry and never moves or syncs
  files; the directory must already exist.
  On Windows use Ubuntu on WSL2 and a folder in your Linux home.
EOF
}

ENROLL=""
if [ "$#" -eq 0 ] && [ -t 0 ] && [ -t 1 ] && [ -t 2 ]; then ENROLL=auto; fi
COMMAND=""
case "${1:-}" in
  activate)
    if [ "$#" -ne 1 ]; then echo "Run genome-sync activate without arguments. Paste the code only at the hidden prompt." >&2; exit 1; fi
    ENROLL=replace; shift ;;
  resume-results)
    # Replan the same destination after the interactive results-only choice.
    [ "$#" -eq 2 ] || exit 1
    ENROLL=resume
    set -- --only results --dest "$2" ;;
  setup|sync|status|destination) COMMAND="$1"; shift ;;
esac
DEST=""; DEST_EXPLICIT=0; ONLY=""; EXCLUDE=""; FILTER_EXPLICIT=0
PRUNE=0; DRYRUN=0; ASSUME_YES=0; JOBS=4; JOBS_EXPLICIT=0; POS=()
while [ $# -gt 0 ]; do
  case "$1" in
    -h|--help) usage; exit 0 ;;
    -d|--dest) DEST="${2:?--dest needs a directory}"; DEST_EXPLICIT=1; shift 2 ;;
    --only) ONLY="${2:?--only needs lab|results}"; FILTER_EXPLICIT=1; shift 2 ;;
    --exclude) EXCLUDE="${2:?--exclude needs lab|results}"; FILTER_EXPLICIT=1; shift 2 ;;
    --prune) PRUNE=1; shift ;;
    --jobs) JOBS="${2:?--jobs needs a number 1..16}"; JOBS_EXPLICIT=1; shift 2 ;;
    -y|--yes) ASSUME_YES=1; shift ;;
    -n|--dry-run) DRYRUN=1; shift ;;
    --) shift; while [ $# -gt 0 ]; do POS+=("$1"); shift; done ;;
    -*) echo "unknown option: $1" >&2; usage; exit 1 ;;
    *) POS+=("$1"); shift ;;
  esac
done
set -- ${POS+"${POS[@]}"}
if [ -z "$COMMAND" ]; then
  if [ "$#" -gt 0 ]; then COMMAND="one-off"; else COMMAND="sync"; fi
fi
if [ "$#" -gt 1 ]; then
  echo "error: expected at most one donor argument" >&2
  usage >&2
  exit 1
fi
KEY_ID="${B2_APPLICATION_KEY_ID:-}"
APP_KEY="${B2_APPLICATION_KEY:-}"
DONOR="${1:-}"

for section in "$ONLY" "$EXCLUDE"; do
  case "$section" in
    ""|lab|results) ;;
    *) echo "error: --only/--exclude must be lab or results (got '$section')" >&2; exit 1 ;;
  esac
done
if [ -n "$ONLY" ] && [ -n "$EXCLUDE" ]; then
  echo "error: use either --only or --exclude, not both" >&2
  exit 1
fi

case "$JOBS" in
  ''|*[!0-9]*) echo "error: --jobs must be an integer between 1 and 16 (got '$JOBS')" >&2; exit 1 ;;
esac
if [ "$JOBS" -lt 1 ] || [ "$JOBS" -gt 16 ]; then
  echo "error: --jobs must be between 1 and 16 (got '$JOBS')" >&2
  exit 1
fi

CLIENT_SRC="$(cd "$(dirname "$0")/.." && pwd -P)" || exit 1
HELPERS="$CLIENT_SRC/genome_sync"
PACKAGED=0
if [ -f "$HELPERS/revision" ]; then
  PACKAGED=1
  B2_RUN=("${GENOME_SYNC_PYTHON%/*}/b2")
fi
if [ "$PACKAGED" -eq 0 ] && [ "$COMMAND" != "destination" ] && ! command -v uvx >/dev/null 2>&1; then
  echo "error: uvx is required; install uv from https://docs.astral.sh/uv/" >&2
  unreachable
fi
if [ "$PACKAGED" -eq 0 ] && [ "$COMMAND" != "one-off" ] && [ "$COMMAND" != "destination" ] \
  && ! command -v uv >/dev/null 2>&1; then
  echo "error: uv is required for secure credential storage; reinstall uv from https://docs.astral.sh/uv/" >&2
  unreachable
fi
PY=()
# The console entry point passes the interpreter uv resolved for the package, so the
# embedded Python never depends on the donor's own python3 (stock macOS ships 3.9).
if [ -n "${GENOME_SYNC_PYTHON:-}" ] && [ -x "${GENOME_SYNC_PYTHON}" ]; then
  PY=("$GENOME_SYNC_PYTHON")
else
  for candidate in python3 python; do
    if command -v "$candidate" >/dev/null 2>&1; then PY=("$candidate"); break; fi
  done
fi
[ "${#PY[@]}" -eq 0 ] && PY=(uv run --no-project python3)

CONFIG_ROOT="${XDG_CONFIG_HOME:-${HOME:?HOME is required}/.config}/genome-sync"
CONFIG_FILE="${CONFIG_ROOT}/config.json"
STATE_ROOT="${XDG_STATE_HOME:-${HOME}/.local/state}/genome-sync"
LOG_FILE="${STATE_ROOT}/sync.log"

config_read() {
  "${PY[@]}" - "$CONFIG_FILE" "$COMMAND" <<'PYEOF'
import json
import os
import stat
import sys
from pathlib import Path

path = Path(sys.argv[1])
try:
    observed = path.lstat()
except FileNotFoundError:
    raise SystemExit("genome-sync is not configured; run `genome-sync setup <donor>`")
if stat.S_ISLNK(observed.st_mode) or not stat.S_ISREG(observed.st_mode):
    raise SystemExit(f"unsafe genome-sync config path: {path}")
if observed.st_mode & 0o077:
    raise SystemExit(f"genome-sync config must be private (chmod 600 {path})")
try:
    payload = json.loads(path.read_text(encoding="utf-8"))
except (OSError, ValueError) as error:
    raise SystemExit(f"invalid genome-sync config: {error}") from error
if not isinstance(payload, dict) or payload.get("schema_version") != "genome-sync-config/v4" or set(payload) != {
    "schema_version", "donor", "destination", "only", "exclude"
} or not {str(payload["only"]), str(payload["exclude"])} <= {"", "lab", "results"}:  # An older client had more sections.
    if sys.argv[2] == "setup":
        print("Existing configuration is unsupported. Starting fresh setup.", file=sys.stderr)
        raise SystemExit(0)
    raise SystemExit("unsupported genome-sync config; run genome-sync setup")
donor = payload.get("donor")
destination = payload.get("destination")
only = payload.get("only", "")
exclude = payload.get("exclude", "")
if not isinstance(donor, str) or not donor or donor in {".", ".."} or any(character not in "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789._-" for character in donor):
    raise SystemExit("invalid donor in genome-sync config")
if not isinstance(destination, str) or not os.path.isabs(destination) or any(character in destination for character in "\n\r\t"):
    raise SystemExit("invalid destination in genome-sync config")
if only and exclude:
    raise SystemExit("genome-sync config cannot combine only and exclude")
print(donor)
print(destination)
print(only)
print(exclude)
print("END", end="")
PYEOF
}

config_write() {
  local donor="$1"
  local destination="$2"
  local only="$3"
  local exclude="$4"
  "${PY[@]}" - "$CONFIG_ROOT" "$CONFIG_FILE" "$donor" "$destination" "$only" "$exclude" <<'PYEOF'
import json
import os
import stat
import sys
import tempfile
from pathlib import Path

root = Path(sys.argv[1])
path = Path(sys.argv[2])
donor = sys.argv[3]
destination = sys.argv[4]
only = sys.argv[5]
exclude = sys.argv[6]
if root.exists():
    observed = root.lstat()
    if stat.S_ISLNK(observed.st_mode) or not stat.S_ISDIR(observed.st_mode):
        raise SystemExit(f"unsafe genome-sync config directory: {root}")
else:
    root.mkdir(parents=True, mode=0o700)
os.chmod(root, 0o700)
descriptor, temporary_name = tempfile.mkstemp(prefix="config.", dir=root)
try:
    with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
        json.dump(
            {
                "schema_version": "genome-sync-config/v4",
                "donor": donor,
                "destination": destination,
                "only": only,
                "exclude": exclude,
            },
            handle,
            sort_keys=True,
            separators=(",", ":"),
        )
        handle.write("\n")
        handle.flush()
        os.fsync(handle.fileno())
    os.chmod(temporary_name, 0o600)
    os.replace(temporary_name, path)
    directory_fd = os.open(root, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(directory_fd)
    finally:
        os.close(directory_fd)
finally:
    try:
        os.unlink(temporary_name)
    except FileNotFoundError:
        pass
PYEOF
}

credential_store() {
  if [ "$PACKAGED" -eq 1 ]; then
    "${PY[@]}" -I "$HELPERS/credentials.py" "$1" "$KEYRING_SERVICE" "$2"
  else
    uv run --no-project --with "keyring==${KEYRING_VERSION}" python3 "$HELPERS/credentials.py" "$1" "$KEYRING_SERVICE" "$2"
  fi
}

config_field() {
  printf '%s\n' "$config_payload" | sed -n "${1}p"
}

config_payload=""
configured_destination=""
configured_only=""
configured_exclude=""
SETUP_REPEATED=0
if [ "$ENROLL" = auto ] && { [ -e "$CONFIG_FILE" ] || [ -L "$CONFIG_FILE" ]; }; then
  ENROLL=""
fi
ENROLLED_PUBKEYS=""
if [ -n "$ENROLL" ]; then
  if [ -n "$KEY_ID$APP_KEY$DONOR" ] ||
     [ "$ASSUME_YES$DRYRUN$PRUNE$JOBS_EXPLICIT" != "0000" ] ||
     { [ "$ENROLL" = replace ] && [ "$DEST_EXPLICIT$FILTER_EXPLICIT" != 00 ]; } ||
     [ ! -t 0 ] || [ ! -t 1 ] || [ ! -t 2 ]; then
    echo "Activation requires a private interactive terminal, no arguments and no environment credentials." >&2
    exit 1
  fi
  expected=""
  if [ -e "$CONFIG_FILE" ] || [ -L "$CONFIG_FILE" ]; then
    config_payload="$(config_read)" || exit 1
    expected="$(config_field 1)"
    [ -n "$expected" ] || exit 1
  fi
  echo "Genome Sync · Keep your activation code private. Press Ctrl-C to cancel." >&2
  credential_payload="$("${PY[@]}" -I -m genome_sync.enrollment "$ENROLL" "$CONFIG_ROOT" "$expected")" || exit 1
  DONOR="${credential_payload%%$'\n'*}"
  credential_payload="${credential_payload#*$'\n'}"
  KEY_ID="${credential_payload%%$'\n'*}"
  credential_payload="${credential_payload#*$'\n'}"
  if [[ "$credential_payload" == *$'\n'* ]]; then
    APP_KEY="${credential_payload%%$'\n'*}"
    ENROLLED_PUBKEYS="${credential_payload#*$'\n'}"
  else
    APP_KEY="$credential_payload"
    ENROLLED_PUBKEYS=""
  fi
  unset credential_payload
  if [ -n "$ENROLLED_PUBKEYS" ]; then
    export GENOME_SYNC_OPERATOR_KEYS="$ENROLLED_PUBKEYS"
  fi
  COMMAND=setup
  echo "Access confirmed. Choose a new private folder, or the same folder to resume." >&2
fi
case "$COMMAND" in
  setup)
    if [ -z "$DONOR" ] || [ -z "$KEY_ID" ] || [ -z "$APP_KEY" ]; then
      echo "error: setup needs B2_APPLICATION_KEY_ID, B2_APPLICATION_KEY, and <donor>" >&2
      usage >&2
      exit 1
    fi
    if [ -e "$CONFIG_FILE" ] || [ -L "$CONFIG_FILE" ]; then
      config_payload="$(config_read)" || exit 1
      configured_donor="$(config_field 1)"
      if [ -n "$config_payload" ] && [ "$(config_field 5)" != "END" ]; then
        echo "error: incomplete genome-sync config" >&2
        exit 1
      fi
      if [ "$configured_donor" = "$DONOR" ]; then
        configured_destination="$(config_field 2)"
        configured_only="$(config_field 3)"
        configured_exclude="$(config_field 4)"
        SETUP_REPEATED=1
        if [ "$FILTER_EXPLICIT" -eq 0 ]; then
          ONLY="$configured_only"
          EXCLUDE="$configured_exclude"
        fi
      fi
    fi
    ;;
  sync)
    if [ -n "$DONOR" ]; then
      echo "error: sync uses the configured donor; run setup to change it" >&2
      exit 1
    fi
    if [ -n "$KEY_ID" ] || [ -n "$APP_KEY" ]; then
      echo "error: B2_APPLICATION_KEY_ID or B2_APPLICATION_KEY is set without a donor; pass <donor> for a one-off sync or unset them to sync the configured donor" >&2
      exit 1
    fi
    if [ "$DEST_EXPLICIT" -eq 1 ]; then
      echo "error: sync uses the configured destination; run setup --dest DIR to change it" >&2
      exit 1
    fi
    config_payload="$(config_read)" || exit 1
    DONOR="$(config_field 1)"
    DEST="$(config_field 2)"
    configured_only="$(config_field 3)"
    configured_exclude="$(config_field 4)"
    if [ "$(config_field 5)" != "END" ]; then
      echo "error: incomplete genome-sync config" >&2
      exit 1
    fi
    if [ "$FILTER_EXPLICIT" -eq 0 ]; then
      ONLY="$configured_only"
      EXCLUDE="$configured_exclude"
    fi
    DEST_EXPLICIT=1
    credential_payload="$(credential_store get "$DONOR")" || {
      echo "Unlock your credential store or contact the operator for a new invitation." >&2
      exit 81
    }
    KEY_ID="${credential_payload%%$'\n'*}"
    APP_KEY="${credential_payload#*$'\n'}"
    unset credential_payload
    ;;
  status)
    if [ -n "$DONOR" ] || [ "$DEST_EXPLICIT" -eq 1 ] || [ -n "$ONLY" ] || [ -n "$EXCLUDE" ] \
      || [ "$PRUNE" -eq 1 ] || [ "$DRYRUN" -eq 1 ] \
      || [ "$JOBS_EXPLICIT" -eq 1 ]; then
      echo "error: status accepts no donor or sync options" >&2
      exit 1
    fi
    config_payload="$(config_read)" || exit 1
    DONOR="$(config_field 1)"
    DEST="$(config_field 2)"
    configured_only="$(config_field 3)"
    configured_exclude="$(config_field 4)"
    if [ "$(config_field 5)" != "END" ]; then
      echo "error: incomplete genome-sync config" >&2
      exit 1
    fi
    if [ -n "$configured_only" ]; then
      configured_selection="$configured_only"
    elif [ -n "$configured_exclude" ]; then
      configured_selection="all except ${configured_exclude}"
    else
      configured_selection="results and lab"
    fi
    printf 'donor=%s\ndestination=%s\ndefault_selection=%s\n' "$DONOR" "$DEST" "$configured_selection"
    credential_store status "$DONOR" || exit 1
    if [ -f "$DEST/$MANIFEST" ]; then
      printf 'local_manifest=%s\n' "$DEST/$MANIFEST"
    else
      printf 'local_manifest=missing\n'
    fi
    printf 'sync_log=%s\n' "$LOG_FILE"
    exit 0
    ;;
  destination)
    if [ -z "$DONOR" ] || [ "$DEST_EXPLICIT" -eq 1 ] || [ -n "$ONLY" ] \
      || [ -n "$EXCLUDE" ] \
      || [ "$PRUNE" -eq 1 ] || [ "$DRYRUN" -eq 1 ] || [ "$ASSUME_YES" -eq 1 ] \
      || [ "$JOBS_EXPLICIT" -eq 1 ]; then
      echo "error: usage: genome-sync destination <directory>" >&2
      exit 1
    fi
    requested_destination="$DONOR"
    config_payload="$(config_read)" || exit 1
    DONOR="$(config_field 1)"
    configured_destination="$(config_field 2)"
    ONLY="$(config_field 3)"
    EXCLUDE="$(config_field 4)"
    if [ "$(config_field 5)" != "END" ]; then
      echo "error: incomplete genome-sync config" >&2
      exit 1
    fi
    DEST="$requested_destination"
    DEST_EXPLICIT=1
    ;;
  one-off)
    if [ -z "$KEY_ID" ] || [ -z "$APP_KEY" ] || [ -z "$DONOR" ]; then
      echo "error: one-off sync needs B2_APPLICATION_KEY_ID, B2_APPLICATION_KEY, and <donor>" >&2
      usage >&2
      exit 1
    fi
    ;;
esac

case "$DONOR" in
  *[!A-Za-z0-9._-]*|.|..) echo "error: donor must be one canonical path segment" >&2; exit 1 ;;
esac

if [ -t 1 ]; then
  B=$'\033[1m'; D=$'\033[2m'; G=$'\033[32m'; BL=$'\033[36m'; Y=$'\033[33m'; R=$'\033[31m'; X=$'\033[0m'
else
  B=""; D=""; G=""; BL=""; Y=""; R=""; X=""
fi
hr() { printf "%s────────────────────────────────────────────────────────%s\n" "$D" "$X"; }
say() { printf "%b\n" "$*"; }
human() { awk -v bytes="$1" 'BEGIN{ if(bytes>=1000000000) printf "%.2f GB", bytes/1000000000; else if(bytes>=1000000) printf "%.2f MB", bytes/1000000; else if(bytes>=1000) printf "%.0f KB", bytes/1000; else printf "%.0f B", bytes }'; }
selection_label() {
  if [ -n "$ONLY" ]; then
    printf '%s only' "$ONLY"
  elif [ -n "$EXCLUDE" ]; then
    printf 'everything except %s' "$EXCLUDE"
  else
    printf 'results and lab'
  fi
}
progress_subject() {
  local relative="$1"
  local filename="${relative##*/}"
  case "$relative" in
    generations/*|results/*) printf 'results · %s' "$filename" ;;
    labs/*) printf 'lab · %s' "$filename" ;;
    sources/*) printf 'source · %s' "$filename" ;;
    *) printf '%s' "$relative" ;;
  esac
}
PROGRESS_FILLED="########################"
PROGRESS_EMPTY="------------------------"
PROGRESS_ACTIVE=0
render_progress() {
  local completed_bytes="$1"
  local total_bytes="$2"
  local completed_files="$3"
  local total_files="$4"
  local label="$5"
  local percent filled empty display
  [ -t 1 ] || return 0
  if [ "$total_bytes" -gt 0 ]; then
    percent=$((completed_bytes * 100 / total_bytes))
  else
    percent=$((completed_files * 100 / total_files))
  fi
  [ "$percent" -gt 100 ] && percent=100
  filled=$((percent * 24 / 100))
  empty=$((24 - filled))
  display="$label"
  [ "${#display}" -gt 42 ] && display="…${display: -41}"
  printf '\r  [%s%s] %3d%%  %d/%d  %-42s\033[K' \
    "${PROGRESS_FILLED:0:filled}" "${PROGRESS_EMPTY:0:empty}" \
    "$percent" "$completed_files" "$total_files" "$display"
  PROGRESS_ACTIVE=1
}
progress_newline() {
  if [ "$PROGRESS_ACTIVE" -eq 1 ]; then
    printf '\n'
    PROGRESS_ACTIVE=0
  fi
}
confirm() {
  [ "$ASSUME_YES" -eq 1 ] && return 0
  local answer
  if { : < /dev/tty > /dev/tty; } 2>/dev/null; then
    printf "%b %s[Y/n]%s " "$1" "$D" "$X" > /dev/tty || return 1
    read -r answer < /dev/tty || return 1
  elif [ -t 0 ]; then
    printf "%b %s[Y/n]%s " "$1" "$D" "$X" >&2
    read -r answer || return 1
  else
    return 0
  fi
  case "$answer" in [Nn]*) return 1 ;; *) return 0 ;; esac
}

# The operating system's own Downloads folder, used only for the first-time setup
# suggestion. Each probe may be missing or fail; a failure falls through to the
# next one, and the answer is always an existing absolute directory, with $HOME
# as the last resort (a headless box has no Downloads folder).
downloads_folder() {
  local home="${HOME:-}" system="" candidate="" user_dirs="" line=""
  [ -n "$home" ] || { printf '.\n'; return 0; }
  if [ "$WSL" -eq 1 ]; then printf '%s\n' "$home"; return; fi
  system="$(uname -s 2>/dev/null)" || system=""
  case "$system" in
    Darwin)
      candidate="${home}/Downloads"
      ;;
    *)
      # XDG desktops: xdg-user-dir answers $HOME itself when no folder is set.
      if command -v xdg-user-dir > /dev/null 2>&1; then
        candidate="$(xdg-user-dir DOWNLOAD 2> /dev/null)" || candidate=""
        [ "${candidate%/}" = "$home" ] && candidate=""
      fi
      user_dirs="${XDG_CONFIG_HOME:-${home}/.config}/user-dirs.dirs"
      if [ -z "$candidate" ] && [ -f "$user_dirs" ] && [ -r "$user_dirs" ]; then
        # Written as XDG_DOWNLOAD_DIR="$HOME/relative" or ="/absolute"; parsed,
        # never sourced. The last assignment wins, as it would for the shell.
        while IFS= read -r line || [ -n "$line" ]; do
          case "$line" in
            XDG_DOWNLOAD_DIR=*)
              line="${line#XDG_DOWNLOAD_DIR=}"
              line="${line#\"}"
              line="${line%\"}"
              case "$line" in
                \$HOME|\$HOME/*) line="${home}${line#\$HOME}" ;;
              esac
              candidate="$line"
              ;;
          esac
        done < "$user_dirs"
      fi
      ;;
  esac
  [ -n "$candidate" ] || candidate="${home}/Downloads"
  candidate="${candidate%/}"
  case "$candidate" in
    /*) [ -d "$candidate" ] && { printf '%s\n' "$candidate"; return 0; } ;;
  esac
  printf '%s\n' "$home"
}


# Shell transfers use this no-follow dirfd guard. The root is
# lexical (never realpath-resolved through a symlink), and every existing path
# component must be a real directory or regular file as appropriate.
fs_guard() {
  local operation="$1"
  shift
  local -a isolate=(-I -S)
  # Only the decoder needs the wheel's zstd dependency.
  if [ "$operation" = decode ]; then isolate=(-I); fi
  "${PY[@]}" "${isolate[@]}" - "$CLIENT_SRC" "$operation" "$DEST_ABS" "$DONOR" "$@" <<'PYEOF'
import errno
import hashlib
import os
import stat
import sys
from pathlib import Path, PurePosixPath

sys.path.insert(0, sys.argv.pop(1))
from genome_sync.storage import sync
operation, root_text, donor, *arguments = sys.argv[1:]
root = Path(root_text)
flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)

def fail(message):
    raise SystemExit(f"unsafe recipient path: {message}")

def deny(create):
    # A permission refusal is the donor's to fix, not an unsafe path: typically a
    # macOS privacy denial on ~/Downloads, or a read-only parent folder.
    retry = " ".join(["genome-sync setup --dest DIR", donor]).strip()
    raise SystemExit(
        f"genome-sync could not {'create' if create else 'open'} {root}: permission denied.\n"
        "On macOS, allow your terminal app to use the Downloads folder (System Settings → "
        f"Privacy & Security → Files and Folders), or choose another folder: {retry}"
    )

def validate_relative(value):
    if not value or "\\" in value or "\x00" in value or "\t" in value or "\n" in value:
        fail("relative path is not canonical")
    path = PurePosixPath(value)
    if path.is_absolute() or path.as_posix() != value or any(part in {"", ".", ".."} for part in path.parts):
        fail("relative path is not canonical")
    return path.parts

def open_directory(name, dir_fd):
    # O_NOFOLLOW alone is not enough: gVisor opens a symlink when O_DIRECTORY is also set
    # (Modal probe 2026-10-14). Check the entry itself, then the identity of what opened.
    observed = os.stat(name, dir_fd=dir_fd, follow_symlinks=False)
    if not stat.S_ISDIR(observed.st_mode):
        raise NotADirectoryError(errno.ENOTDIR, "not a real directory", name)
    child_fd = os.open(name, flags, dir_fd=dir_fd)
    opened = os.fstat(child_fd)
    if (opened.st_dev, opened.st_ino) != (observed.st_dev, observed.st_ino):
        os.close(child_fd)
        raise NotADirectoryError(errno.ENOTDIR, "directory changed while opening", name)
    return child_fd

def open_root(create=False):
    if not root.is_absolute():
        fail("destination root is not absolute")
    current_fd = os.open(root.anchor, flags)
    try:
        for part in root.parts[1:]:
            if create:
                try:
                    os.mkdir(part, mode=0o700, dir_fd=current_fd)
                    sync(current_fd)
                except FileExistsError:
                    pass
                except PermissionError:
                    deny(create)
            try:
                child_fd = open_directory(part, current_fd)
            except PermissionError:
                deny(create)
            except OSError as error:
                fail(f"destination ancestor is not a real directory: {part}: {error}")
            os.close(current_fd)
            current_fd = child_fd
        return current_fd
    except BaseException:
        os.close(current_fd)
        raise

def validate_root(create=False):
    root_fd = open_root(create=create)
    os.close(root_fd)

def open_parent(relative, create=False):
    parts = validate_relative(relative)
    parent_fd = open_root()
    try:
        for part in parts[:-1]:
            if create:
                try:
                    os.mkdir(part, mode=0o700, dir_fd=parent_fd)
                    sync(parent_fd)
                except FileExistsError:
                    pass
            child_fd = open_directory(part, parent_fd)
            os.close(parent_fd)
            parent_fd = child_fd
        return parent_fd, parts[-1]
    except Exception:
        os.close(parent_fd)
        raise

def validate_tree(directory_fd, display):
    try:
        names = os.listdir(directory_fd)
    except OSError as error:
        fail(f"could not list destination directory {display}: {error}")
    for name in names:
        display_path = f"{display}/{name}"
        try:
            observed = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
        except OSError as error:
            fail(f"destination changed during validation at {display_path}: {error}")
        if stat.S_ISLNK(observed.st_mode):
            fail(f"symlink found inside destination: {display_path}")
        if stat.S_ISDIR(observed.st_mode):
            try:
                child_fd = open_directory(name, directory_fd)
            except OSError as error:
                fail(f"destination directory changed during validation at {display_path}: {error}")
            try:
                validate_tree(child_fd, display_path)
            finally:
                os.close(child_fd)
        elif not stat.S_ISREG(observed.st_mode):
            fail(f"non-regular file found inside destination: {display_path}")

validate_root(create=operation == "create-root")

if operation in {"validate-root", "create-root"}:
    pass
elif operation == "validate-tree":
    root_fd = open_root()
    try:
        validate_tree(root_fd, str(root))
    finally:
        os.close(root_fd)
elif operation == "hash":
    parent_fd, name = open_parent(arguments[0])
    try:
        file_fd = os.open(name, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0), dir_fd=parent_fd)
        try:
            before = os.fstat(file_fd)
            if not stat.S_ISREG(before.st_mode):
                fail(f"hash target is not regular: {arguments[0]}")
            sha1 = hashlib.sha1(usedforsecurity=False)
            sha256 = hashlib.sha256()
            while True:
                chunk = os.read(file_fd, 8 * 1024 * 1024)
                if not chunk:
                    break
                sha1.update(chunk)
                sha256.update(chunk)
            after = os.fstat(file_fd)
            identity = lambda value: (value.st_dev, value.st_ino, value.st_mode, value.st_size, value.st_mtime_ns, value.st_ctime_ns)
            if identity(before) != identity(after):
                fail(f"file changed while hashing: {arguments[0]}")
            print(f"{after.st_size}\t{sha1.hexdigest()}\t{sha256.hexdigest()}")
        finally:
            os.close(file_fd)
    finally:
        os.close(parent_fd)
elif operation == "copy":
    relative, temporary_text = arguments
    temporary = Path(temporary_text)
    try:
        temporary.relative_to(root)
    except ValueError:
        fail("temporary reuse copy escaped destination root")
    temp_stat = temporary.lstat()
    if stat.S_ISLNK(temp_stat.st_mode) or not stat.S_ISREG(temp_stat.st_mode):
        fail("temporary reuse target is not a regular file")
    parent_fd, name = open_parent(relative)
    try:
        source_fd = os.open(name, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0), dir_fd=parent_fd)
        try:
            before = os.fstat(source_fd)
            if not stat.S_ISREG(before.st_mode):
                fail(f"reuse source is not regular: {relative}")
            temporary_fd = os.open(
                temporary,
                os.O_WRONLY | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0),
            )
            try:
                sha1 = hashlib.sha1(usedforsecurity=False)
                sha256 = hashlib.sha256()
                copied = 0
                while True:
                    chunk = os.read(source_fd, 8 * 1024 * 1024)
                    if not chunk:
                        break
                    sha1.update(chunk)
                    sha256.update(chunk)
                    copied += len(chunk)
                    remaining = memoryview(chunk)
                    while remaining:
                        written = os.write(temporary_fd, remaining)
                        if written <= 0:
                            fail(f"could not copy reuse source: {relative}")
                        remaining = remaining[written:]
                sync(temporary_fd)
            finally:
                os.close(temporary_fd)
            after = os.fstat(source_fd)
            identity = lambda value: (
                value.st_dev,
                value.st_ino,
                value.st_mode,
                value.st_size,
                value.st_mtime_ns,
                value.st_ctime_ns,
            )
            if identity(before) != identity(after) or copied != after.st_size:
                fail(f"reuse source changed while copying: {relative}")
            print(f"{copied}\t{sha1.hexdigest()}\t{sha256.hexdigest()}")
        finally:
            os.close(source_fd)
    finally:
        os.close(parent_fd)
elif operation == "decode":
    from genome_sync.storage import Refused
    from genome_sync.transport import decode_frame
    # Stream-decode one verified zstd transport object (a private temp under the
    # destination) into a second private temp and hash the decoded bytes. Output
    # is capped at the activated logical size: a stream that decodes to more is
    # rejected after at most that size plus one byte (decompression-bomb guard).
    source_relative, target_text, limit_text = arguments
    if not limit_text.isdigit():
        fail("decode limit is not a non-negative integer")
    limit = int(limit_text)
    target = Path(target_text)
    try:
        target.relative_to(root)
    except ValueError:
        fail("temporary decode target escaped destination root")
    target_stat = target.lstat()
    if stat.S_ISLNK(target_stat.st_mode) or not stat.S_ISREG(target_stat.st_mode):
        fail("temporary decode target is not a regular file")
    parent_fd, name = open_parent(source_relative)
    try:
        source_fd = os.open(name, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0), dir_fd=parent_fd)
    finally:
        os.close(parent_fd)
    with os.fdopen(source_fd, "rb") as source:
        before = os.fstat(source.fileno())
        if not stat.S_ISREG(before.st_mode):
            fail(f"decode source is not regular: {source_relative}")
        target_fd = os.open(target, os.O_WRONLY | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0))
        try:
            sha1 = hashlib.sha1(usedforsecurity=False)
            sha256 = hashlib.sha256()
            decoded = 0
            try:
                for chunk in decode_frame(source, limit):
                    decoded += len(chunk)
                    sha1.update(chunk)
                    sha256.update(chunk)
                    remaining = memoryview(chunk)
                    while remaining:
                        written = os.write(target_fd, remaining)
                        if written <= 0:
                            fail(f"could not write decoded transport object: {source_relative}")
                        remaining = remaining[written:]
            except Refused as error:
                raise SystemExit(f"transport object {source_relative}: {error}") from None
            sync(target_fd)
        finally:
            os.close(target_fd)
        after = os.fstat(source.fileno())
    identity = lambda value: (value.st_dev, value.st_ino, value.st_mode, value.st_size, value.st_mtime_ns, value.st_ctime_ns)
    if identity(before) != identity(after):
        fail(f"transport object changed while decoding: {source_relative}")
    print(f"{decoded}\t{sha1.hexdigest()}\t{sha256.hexdigest()}")
elif operation == "install":
    relative, temporary_text = arguments
    temporary = Path(temporary_text)
    try:
        temporary.relative_to(root)
    except ValueError:
        fail("temporary download escaped destination root")
    temp_stat = temporary.lstat()
    if stat.S_ISLNK(temp_stat.st_mode) or not stat.S_ISREG(temp_stat.st_mode):
        fail("temporary download is not a regular file")
    with os.fdopen(os.open(temporary, os.O_RDONLY | os.O_NOFOLLOW), "rb") as staged:
        if relative.startswith(("generations/", "results/", "sources/")):
            os.fchmod(staged.fileno(), 0o400)
        sync(staged.fileno())
    parent_fd, name = open_parent(relative, create=True)
    try:
        try:
            target_stat = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
        except FileNotFoundError:
            target_stat = None
        if target_stat is not None and relative.startswith("generations/") and not relative.startswith("generations/.staging-"):
            fail(f"immutable destination already exists: {relative}")
        if target_stat is not None and not stat.S_ISREG(target_stat.st_mode):
            fail(f"replacement target is not regular: {relative}")
        os.replace(temporary, name, dst_dir_fd=parent_fd)
        sync(parent_fd)
    finally:
        os.close(parent_fd)
else:
    fail(f"unknown guard operation: {operation}")
PYEOF
}

manifest_donor() {
  [ -f "$1/$MANIFEST" ] || return 0
  "${PY[@]}" -I -c 'import sys; sys.path.insert(0, sys.argv[1]); from genome_sync.sync_bridge import donor_of; from pathlib import Path; print(donor_of(Path(sys.argv[2])))' "$CLIENT_SRC" "$1" 2>/dev/null || true
}

say "\n${B}${BL}  Your genome data${X}"
hr
if { { [ "$COMMAND" = "sync" ] && [ -n "$ONLY$EXCLUDE" ]; } || [ "$COMMAND" = "one-off" ]; } && [ "$FILTER_EXPLICIT" -eq 0 ] \
  && [ "$ASSUME_YES" -eq 0 ] && [ -t 0 ] && [ -t 1 ]; then
  # A one-off run has no saved configuration, so "results and lab" would be a
  # fallback presented as a decision. Ask, defaulting to the same both.
  if [ "$COMMAND" = "one-off" ]; then
    saved_selection="both"
  else
    saved_selection="$(selection_label)"
  fi
  while :; do
    printf "%b" "  What should be synced? results, lab, or both ${D}[${saved_selection}]${X} "
    read -r selected_section || selected_section=""
    case "$selected_section" in
      "") break ;;
      results|r) ONLY="results"; EXCLUDE=""; break ;;
      lab|l) ONLY="lab"; EXCLUDE=""; break ;;
      both|b) ONLY=""; EXCLUDE=""; break ;;
      *) say "  ${Y}Enter results, lab, or both.${X}" ;;
    esac
  done
fi
if [ "$COMMAND" = "setup" ] && [ "$FILTER_EXPLICIT" -eq 0 ]; then
  if [ "$SETUP_REPEATED" -eq 0 ]; then
    ONLY=""
    EXCLUDE=""
    saved_selection="both"
  else
    saved_selection="$(selection_label)"
  fi
  if [ -z "$ENROLL" ] && [ "$ASSUME_YES" -eq 0 ] && [ -t 0 ] && [ -t 1 ]; then
    while :; do
      printf "%b" "  Sync results, lab, or both? ${D}[${saved_selection}]${X} "
      read -r selected_section || selected_section=""
      case "$selected_section" in
        "") break ;;
        results|r) ONLY="results"; EXCLUDE=""; break ;;
        lab|l) ONLY="lab"; EXCLUDE=""; break ;;
        both|b) ONLY=""; EXCLUDE=""; break ;;
        *) say "  ${Y}Enter results, lab, or both.${X}" ;;
      esac
    done
  fi
fi
if [ "$DEST_EXPLICIT" -eq 0 ]; then
  if [ "$COMMAND" = "setup" ]; then
    if [ "$SETUP_REPEATED" -eq 1 ]; then
      suggested_destination="$configured_destination"
    else
      if [ -n "$ENROLL" ]; then suggested_destination="$(downloads_folder)/Genome"
      else suggested_destination="$(downloads_folder)/${DONOR}-genome"; fi
    fi
    DEST="$suggested_destination"
    if [ "$ASSUME_YES" -eq 0 ] && [ -t 0 ] && [ -t 1 ]; then
      printf "%b" "  Save your genome data where? ${D}[${suggested_destination}]${X} "
      read -r chosen_destination || chosen_destination=""
      [ -n "$chosen_destination" ] && DEST="$chosen_destination"
    fi
  else
    DEST="./${DONOR}-genome"
  fi
fi
DEST_ABS="$("${PY[@]}" - "$DEST" <<'PYEOF'
import os, sys
print(os.path.abspath(os.path.expanduser(sys.argv[1])))
PYEOF
)"
if [ "$WSL" -eq 1 ]; then
  parent="$DEST_ABS"
  while [ ! -e "$parent" ] && [ "$parent" != "/" ]; do parent="$(dirname "$parent")"; done
  case "$(stat -f -c %T -- "$parent" 2>/dev/null)" in
    9p|drvfs|v9fs|"")
      echo "Choose a private folder in your Linux home on WSL2, such as ~/Genome." >&2
      exit 1 ;;
  esac
fi
if [ "$COMMAND" = "destination" ]; then
  if [ ! -d "$DEST_ABS" ]; then
    echo "error: destination must already exist: $DEST_ABS" >&2
    echo "genome-sync does not move files; move or create the folder first" >&2
    exit 1
  fi
  fs_guard validate-root || exit 1
  existing_donor="$(manifest_donor "$DEST_ABS")"
  if [ -n "$existing_donor" ] && [ "$existing_donor" != "$DONOR" ]; then
    echo "error: $DEST_ABS belongs to donor $existing_donor, not $DONOR" >&2
    exit 1
  fi
  if ! config_write "$DONOR" "$DEST_ABS" "$ONLY" "$EXCLUDE"; then
    echo "error: could not save the new genome-sync destination" >&2
    exit 1
  fi
  printf 'destination changed\nfrom=%s\nto=%s\n' "$configured_destination" "$DEST_ABS"
  printf 'No files were moved or synchronized. Run `genome-sync` to check the new folder.\n'
  exit 0
fi
say "  ${B}Selection:${X}   $(selection_label)"
say "  ${B}Destination:${X} ${DEST_ABS}"
SPACE_ROOT="$DEST_ABS"
while [ ! -d "$SPACE_ROOT" ] && [ "$SPACE_ROOT" != "/" ]; do SPACE_ROOT="$(dirname "$SPACE_ROOT")"; done
say "  ${D}Safety: files must belong to a completed snapshot and match its manifest hashes.${X}"
# Dry runs use private scratch even when the requested folder does not exist.
DRY_ROOT=""
if [ "$DRYRUN" -eq 1 ] && [ ! -e "$DEST_ABS" ]; then
  DRY_ROOT="$(mktemp -d "${TMPDIR:-/tmp}/genome-preview.XXXXXX")" || exit 1
  DEST_ABS="$(cd "$DRY_ROOT" && pwd -P)" || exit 1
  trap 'rmdir "$DRY_ROOT"' EXIT
fi
fs_guard create-root || exit 1

existing_donor="$(manifest_donor "$DEST_ABS")"
if [ -n "$existing_donor" ] && [ "$existing_donor" != "$DONOR" ]; then
  say "\n${R}  Refusing to sync.${X} ${B}${DEST_ABS}${X} belongs to ${B}${existing_donor}${X}, not ${DONOR}."
  exit 1
fi
if [ -n "$ENROLL" ] && { [ "$SETUP_REPEATED" -eq 0 ] || [ "$DEST_ABS" != "$configured_destination" ]; }; then
  "${PY[@]}" -I -m genome_sync.enrollment folder "$CONFIG_ROOT" "$DEST_ABS" >/dev/null || exit 1
fi
if [ -z "$existing_donor" ] && [ -z "$ENROLL" ]; then
  if [ -n "$(find "$DEST_ABS" -type f ! -name '.*' -print -quit 2>/dev/null)" ]; then
    say "  ${Y}${DEST_ABS} has files but no valid genome manifest.${X}"
    confirm "  Sync into it anyway?" || exit 1
  elif [ "$DEST_EXPLICIT" -eq 0 ]; then
    confirm "  Download to ${B}${DEST_ABS}${X}?" || exit 1
  fi
fi

CONTROL_DIR="$(mktemp -d "${TMPDIR:-/tmp}/genome-download.XXXXXX")" || exit 1
chmod 700 "$CONTROL_DIR"
CONTROL_DIR="$(cd "$CONTROL_DIR" && pwd -P)" || exit 1
TEMP_PARENT="$DEST_ABS"
[ "$DRYRUN" -eq 1 ] && TEMP_PARENT="$CONTROL_DIR"
TEMP_ROOT=""
make_temp_root() {
  TEMP_ROOT="$(mktemp -d "${TEMP_PARENT}/.genome-download-tmp.XXXXXX")" || exit 1
  chmod 700 "$TEMP_ROOT" || exit 1
  printf 'genome-sync-temp/v1\n' > "$TEMP_ROOT/.genome-sync-temp" || exit 1
  chmod 600 "$TEMP_ROOT/.genome-sync-temp" || exit 1
}
if [ "$DRYRUN" -eq 1 ]; then
  make_temp_root
fi
RAWJSON="$CONTROL_DIR/remote.json"
VERIFIED="$CONTROL_DIR/verified.tsv"
TODO="$CONTROL_DIR/todo.tsv"
PRUNES="$CONTROL_DIR/prunes.txt"
HASHES="$CONTROL_DIR/local-hashes.tsv"
sync_bridge() {
  "${PY[@]}" -I -c 'import runpy,sys; sys.path.insert(0,sys.argv.pop(1)); runpy.run_module("genome_sync.sync_bridge",run_name="__main__")' "$CLIENT_SRC" "$@"
}
LOCAL_INDEX="$CONTROL_DIR/local-content-index.tsv"
SESSION_LOG="$CONTROL_DIR/sync.log"
touch "$VERIFIED" "$TODO" "$PRUNES" "$HASHES" "$LOCAL_INDEX" "$CONTROL_DIR/managed.txt" || exit 1
# A lost line in a work list would end in a manifest that describes other files.
append() {
  local list="$1"; shift
  printf "$@" >> "$list" && return 0
  progress_newline
  say "\n${R}  Could not write ${list}. Check the free disk space there. The new files were not activated.${X}"
  exit 1
}
LOG_PERSISTED=0
download_process_id=""
SYNC_LOCK_PID=""
SYNC_LOCK_HELD=0
PREFETCH_DIR=""
PREFETCH_PIDS=""
PREFETCH_PRODUCER_PID=""
PREFETCH_SLOTS_FIFO=""
log_event() {
  printf '%s\t%s\n' "$(date -u '+%Y-%m-%dT%H:%M:%SZ')" "$*" >> "$SESSION_LOG"
}
persist_log() {
  [ "$DRYRUN" -eq 1 ] && return 0
  [ "$LOG_PERSISTED" -eq 1 ] && return 0
  LOG_PERSISTED=1
  [ -s "$SESSION_LOG" ] || return 0
  "${PY[@]}" - "$STATE_ROOT" "$LOG_FILE" "$SESSION_LOG" <<'PYEOF'
import os
import stat
import sys
from pathlib import Path

root = Path(sys.argv[1])
path = Path(sys.argv[2])
session = Path(sys.argv[3])
if root.exists():
    observed = root.lstat()
    if stat.S_ISLNK(observed.st_mode) or not stat.S_ISDIR(observed.st_mode):
        raise SystemExit(f"unsafe genome-sync state directory: {root}")
else:
    root.mkdir(parents=True, mode=0o700)
os.chmod(root, 0o700)
flags = os.O_WRONLY | os.O_APPEND | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0)
descriptor = os.open(path, flags, 0o600)
try:
    observed = os.fstat(descriptor)
    if not stat.S_ISREG(observed.st_mode):
        raise SystemExit(f"unsafe genome-sync log path: {path}")
    os.fchmod(descriptor, 0o600)
    payload = session.read_bytes()
    while payload:
        written = os.write(descriptor, payload)
        if written <= 0:
            raise SystemExit("could not append genome-sync log")
        payload = payload[written:]
    os.fsync(descriptor)
finally:
    os.close(descriptor)
PYEOF
}
stop_prefetch() {
  # Best-effort teardown of the background producer and any in-flight download
  # workers. Workers only ever write inside TEMP_ROOT, so a late worker cannot
  # corrupt the destination; this only avoids leaving orphaned b2 processes.
  [ -n "$PREFETCH_PRODUCER_PID" ] && kill -TERM "$PREFETCH_PRODUCER_PID" 2>/dev/null
  if [ -n "$PREFETCH_PIDS" ] && [ -f "$PREFETCH_PIDS" ]; then
    while IFS= read -r prefetch_worker_pid; do
      [ -n "$prefetch_worker_pid" ] && kill -TERM "$prefetch_worker_pid" 2>/dev/null
    done < "$PREFETCH_PIDS"
  fi
}
report_closed() {
  [ -f "$DEST_ABS/$MANIFEST" ] && [ ! -f "$DEST_ABS/donor_report.txt" ]
}
release_sync_lock() {
  if [ "$SYNC_LOCK_HELD" -eq 1 ]; then
    exec 8>&-
    SYNC_LOCK_HELD=0
  fi
  if [ -n "$SYNC_LOCK_PID" ]; then
    wait "$SYNC_LOCK_PID" 2>/dev/null || true
    SYNC_LOCK_PID=""
  fi
}
acquire_sync_lock() {
  [ "$DRYRUN" -eq 0 ] || return 0
  local lock_in="${CONTROL_DIR}/sync-lock.in"
  local lock_out="${CONTROL_DIR}/sync-lock.out"
  local lock_err="${CONTROL_DIR}/sync-lock.err"
  mkfifo "$lock_in" "$lock_out" || exit 1
  "${PY[@]}" -I -c 'import runpy,sys; sys.path.insert(0,sys.argv.pop(1)); runpy.run_module("genome_sync.sync_bridge",run_name="__main__")' \
    "$CLIENT_SRC" lock "$DEST_ABS" < "$lock_in" > "$lock_out" 2>"$lock_err" &
  SYNC_LOCK_PID=$!
  exec 8>"$lock_in"
  SYNC_LOCK_HELD=1
  local lock_reply=""
  IFS= read -r lock_reply < "$lock_out" || lock_reply=""
  if [ "$lock_reply" != "LOCKED" ]; then
    release_sync_lock
    local err_msg=""
    [ -f "$lock_err" ] && err_msg="$(cat "$lock_err")"
    say "\n${R}  ${err_msg:-another genome-sync is already running on ${DEST_ABS}.}${X}"
    exit 1
  fi
}
cleanup() {
  local exit_code=$?
  stop_prefetch
  if report_closed; then
    say "  ${Y}Report closed. Run genome-sync sync --only results. A newer release, correction or withdrawal is not installed here yet.${X}"
  fi
  if [ "$exit_code" -ne 0 ]; then
    log_event "finish status=failed exit_code=${exit_code}"
  fi
  persist_log >/dev/null 2>&1 || true
  if [ -n "$TEMP_ROOT" ] && [ -d "$TEMP_ROOT" ] && [ ! -L "$TEMP_ROOT" ]; then
    if [ -e "$TEMP_ROOT/.genome-rollback-keep" ] \
      || [ -n "$(find "$TEMP_ROOT" -name '*.old' -print -quit 2>/dev/null)" ]; then
      say "  ${Y}Preserving unresolved rollback backups in ${TEMP_ROOT}.${X}"
    else
      rm -rf -- "$TEMP_ROOT" || true
    fi
  fi
  release_sync_lock
  rm -rf -- "$CONTROL_DIR" || true
  if [ -n "$DRY_ROOT" ]; then rmdir "$DRY_ROOT"; fi
  return "$exit_code"
}
terminate() {
  local exit_code="$1"
  trap - HUP INT TERM
  stop_prefetch
  if [ -n "$download_process_id" ] && kill -0 "$download_process_id" 2>/dev/null; then
    kill -TERM "$download_process_id" 2>/dev/null || true
    wait "$download_process_id" 2>/dev/null || true
  fi
  exit "$exit_code"
}
trap cleanup EXIT
trap 'terminate 129' HUP
trap 'terminate 130' INT
trap 'terminate 143' TERM
log_event "start donor=${DONOR} selection=$(selection_label) destination=${DEST_ABS} source=b2://${BUCKET}/${DONOR}/"

export PYTHONWARNINGS=ignore
export B2_ACCOUNT_INFO="$CONTROL_DIR/b2-account-info"
B2_APPLICATION_KEY_ID="$KEY_ID" B2_APPLICATION_KEY="$APP_KEY" \
  "${B2_RUN[@]}" account authorize >/dev/null 2>"$CONTROL_DIR/auth.error" || {
    if grep -Eqi 'unauthorized|bad_auth_token|invalid.application.key|invalid_auth_token|no listBuckets|invalid_auth|401|403' "$CONTROL_DIR/auth.error"; then
      say "\n${R}  Access denied. Contact the operator for a new invitation.${X}"
      exit 82
    fi
    say "\n${R}  Unable to confirm access. Check your connection and retry.${X}"
    exit 83
  }
list_remote() {
  "${B2_RUN[@]}" ls --recursive --json "b2://${BUCKET}/${DONOR}/" > "$RAWJSON" && return 0
  return 1
}
list_remote || { say "\n${R}  Could not list your files.${X}"; unreachable; }

if [ "$DRYRUN" -eq 0 ]; then
  acquire_sync_lock
  sync_bridge sweep "$DEST_ABS" || exit 1
fi

sync_bridge plan "$RAWJSON" "$DONOR" "$ONLY" "$EXCLUDE" "$BUCKET" "$CONTROL_DIR" "$B2_VERSION" "$DEST_ABS" "$CLIENT_SRC" "$DRYRUN" "$PRUNE" > "$VERIFIED" \
  || { say "\n${R}  The remote listing or signed control evidence violated delivery-wire-v1.${X}"; exit 1; }

save_operator_pubkeys() {
  if [ -z "$ENROLLED_PUBKEYS" ]; then
    if [ "$ENROLL" = "replace" ]; then
      rm -f -- "${CONFIG_ROOT}/operator-keys.json" || true
    fi
    return 0
  fi
  "${PY[@]}" -I -c '
import sys
sys.path.insert(0, sys.argv[1])
from pathlib import Path
from genome_sync import store, wire
from genome_sync.storage import decode, encode, mkdir, put
cfg = Path(sys.argv[2])
parsed = decode(sys.argv[3])
wire.validate_pubkeys(parsed)
mkdir(cfg)
put(cfg / store.OPERATOR_KEYS_FILE, encode(parsed, wire=True), mode=0o600)
' "$CLIENT_SRC" "$CONFIG_ROOT" "$ENROLLED_PUBKEYS"
}

save_setup_state() {
  [ "$DRYRUN" -eq 0 ] || return 0
  if [ "$COMMAND" = "setup" ] || [ "$COMMAND" = "sync" ]; then
    preference_only="$ONLY"
    preference_exclude="$EXCLUDE"
    if [ "$COMMAND" = "sync" ]; then
      preference_only="$configured_only"
      preference_exclude="$configured_exclude"
    fi
    if [ "$COMMAND" = "setup" ]; then
      GENOME_SYNC_KEY_ID="$KEY_ID" GENOME_SYNC_APPLICATION_KEY="$APP_KEY" \
        credential_store set "$DONOR" \
        || { say "\n${R}  Could not store the credential securely.${X}"; exit 1; }
      save_operator_pubkeys || { say "\n${R}  Could not save pinned operator public keys.${X}"; exit 1; }
    fi
    if ! config_write "$DONOR" "$DEST_ABS" "$preference_only" "$preference_exclude"; then
      if [ "$COMMAND" = "setup" ] && [ "$SETUP_REPEATED" -eq 0 ]; then
        credential_store delete "$DONOR" >/dev/null 2>&1 || true
      fi
      say "${Y}  Data synchronized, but the saved configuration could not be updated.${X}"
      exit 1
    fi
    if [ -n "$ENROLL" ]; then
      "${PY[@]}" -I -m genome_sync.enrollment finish "$CONFIG_ROOT" "$KEY_ID" >/dev/null ||
        say "  Access saved. Could not remove the temporary setup entry."
    fi
    if [ "$COMMAND" = "setup" ]; then
      say "  ${G}securely configured future syncs for ${DEST_ABS}${X}"
    fi
  fi
  unset KEY_ID APP_KEY B2_APPLICATION_KEY_ID B2_APPLICATION_KEY
}

if [ -f "$CONTROL_DIR/inactive" ]; then
  inactive_status="$(cat "$CONTROL_DIR/inactive")"
  save_setup_state
  say "\n${Y}  Remote status is ${inactive_status} (no active generation). Check ${DEST_ABS}/START_HERE.md.${X}"
  log_event "finish status=${inactive_status}"
  persist_log >/dev/null 2>&1 || true
  exit 0
fi

fs_guard validate-tree || exit 1
if [ -z "$TEMP_ROOT" ]; then
  make_temp_root
fi

verified_file_count=$(wc -l < "$VERIFIED" | tr -d ' ')
verified_bytes=$(awk -F '\t' '{total += $2} END {printf "%.0f", total}' "$VERIFIED")
say "  ${G}Verified remote snapshot:${X} ${verified_file_count} files, $(human "$verified_bytes")"
log_event "verified remote_files=${verified_file_count} remote_bytes=${verified_bytes}"

say "  ${G}Materialization:${X} all ${verified_file_count} verified files selected"

if [ "$COMMAND" != "setup" ]; then
  unset KEY_ID APP_KEY B2_APPLICATION_KEY_ID B2_APPLICATION_KEY
fi

new=0; changed=0; unchanged=0; reused=0; total_xfer=0; local_reuse_bytes=0
# Disk need: bytes that end up installed, plus the stored zstd temps that can sit
# beside their decoded output (at most JOBS of them in flight at once).
verified_local=0; install_bytes=0; encoded_downloads=0; max_encoded_stored=0
scan_index=0; scan_count=$(wc -l < "$VERIFIED" | tr -d ' ')
# TODO columns: state, remote SHA-1, stored bytes, stored SHA-256, B2 key, local
# path, encoding, local bytes, local SHA-256, reuse source. The reuse source stays
# LAST: it may be empty, and `read` collapses consecutive tabs mid-line.
while IFS=$'\t' read -r remote_sha1 size expected_sha256 key relative encoding logical_size logical_sha256; do
  [ -n "$relative" ] || continue
  case "$encoding" in identity|zstd) ;; *) say "${R}malformed verified plan row: ${relative}${X}"; exit 1 ;; esac
  scan_index=$((scan_index + 1))
  local_path="${DEST_ABS}/${relative}"
  # A zstd row is installed decoded, so the local file is judged by its logical
  # identity, never by the stored transport object's bytes.
  if [ "$encoding" = "zstd" ]; then
    local_size="$logical_size"; local_sha256="$logical_sha256"
  else
    local_size="$size"; local_sha256="$expected_sha256"
  fi
  if [ ! -e "$local_path" ]; then
    new=$((new + 1))
    reuse_source="$(awk -F '\t' -v wanted_size="$local_size" -v wanted_sha256="$local_sha256" '$1 == wanted_size && $3 == wanted_sha256 {print $4; exit}' "$LOCAL_INDEX")"
    if [ -n "$reuse_source" ]; then
      reuse_check="$(fs_guard hash "$reuse_source" 2>/dev/null)" || reuse_check=""
      [ "${reuse_check##*$'\t'}" = "$local_sha256" ] || reuse_source=""
    fi
    if [ -n "$reuse_source" ]; then
      reused=$((reused + 1)); local_reuse_bytes=$((local_reuse_bytes + local_size))
      append "$TODO" 'reused-local\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$remote_sha1" "$size" "$expected_sha256" "$key" "$relative" "$encoding" "$logical_size" "$logical_sha256" "$reuse_source"
    else
      total_xfer=$((total_xfer + size)); install_bytes=$((install_bytes + local_size))
      if [ "$encoding" = "zstd" ]; then
        encoded_downloads=$((encoded_downloads + 1))
        [ "$size" -gt "$max_encoded_stored" ] && max_encoded_stored="$size"
      fi
      append "$TODO" 'new\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t\n' "$remote_sha1" "$size" "$expected_sha256" "$key" "$relative" "$encoding" "$logical_size" "$logical_sha256"
    fi
  elif [ ! -f "$local_path" ] || [ -L "$local_path" ]; then
    say "${R}unsafe local target: ${relative}${X}"; exit 1
  else
    observed="$(fs_guard hash "$relative")" || exit 1
    IFS=$'\t' read -r observed_size observed_sha1 observed_sha256 <<EOF
$observed
EOF
    if [ "$observed_size" = "$local_size" ] && [ "$observed_sha256" = "$local_sha256" ]; then
      unchanged=$((unchanged + 1)); verified_local=$((verified_local + local_size))
      if [ "$encoding" = "zstd" ]; then
        # The local file is the decoded form: no B2 object ever held these exact
        # bytes, so there is no remote SHA-1 to record for them.
        append "$HASHES" '%s\t%s\t%s\t%s\t%s\n' "$relative" "$local_size" "unverified" "$observed_sha256" "activated_plan_logical_sha256_verified"
      else
        proof="activated_plan_sha256_verified"
        append "$HASHES" '%s\t%s\t%s\t%s\t%s\n' "$relative" "$size" "$remote_sha1" "$observed_sha256" "$proof"
      fi
    else
      if ! grep -Fxqs -- "$relative" "$CONTROL_DIR/managed.txt"; then
        progress_newline
        say "\n${R}  ${relative} is already in this folder with other contents and is not in this store's manifest. Move it away or choose an empty folder. No file was replaced.${X}"
        exit 1
      fi
      changed=$((changed + 1)); total_xfer=$((total_xfer + size)); install_bytes=$((install_bytes + local_size))
      if [ "$encoding" = "zstd" ]; then
        encoded_downloads=$((encoded_downloads + 1))
        [ "$size" -gt "$max_encoded_stored" ] && max_encoded_stored="$size"
      fi
      if [ "$remote_sha1" = "unverified" ]; then state="updated-unverified"; else state="updated"; fi
      append "$TODO" '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t\n' "$state" "$remote_sha1" "$size" "$expected_sha256" "$key" "$relative" "$encoding" "$logical_size" "$logical_sha256"
    fi
  fi
  render_progress 0 0 "$scan_index" "$scan_count" "checking · $(progress_subject "$relative")"
done < "$VERIFIED"
progress_newline

if [ -n "$existing_donor" ]; then
  # Scan the retained history once, even with many prior deliveries.
  awk -F '\t' -v only="$ONLY" -v exclude="$EXCLUDE" '
    FILENAME == ARGV[1] { selected[$5] = 1; next }
    $4 ~ /^\.genome-sync\/staged-labs\// { next }
    $4 != "" && !($4 in selected) {
      path = $4
      sub(/^_retained\//, "", path)
      split(path, parts, "/")
      section = parts[1] == "labs" ? "lab" : "results"
      if ((!only || only == section) && exclude != section) print $4
    }
  ' "$VERIFIED" "$LOCAL_INDEX" > "$PRUNES" || exit 1
fi
prune_n=$(wc -l < "$PRUNES" | tr -d ' ')
# Entries not yet under the retention attic get MOVED there on a keep run; entries
# already under `_retained/` only need reporting (or deletion under --prune).
move_n=$(grep -cv '^_retained/' "$PRUNES" || true)
attic_n=$((prune_n - move_n))
absent_summary=""
if [ "$prune_n" -gt 0 ]; then
  if [ "$PRUNE" -eq 1 ]; then
    absent_summary=" · ${R}${prune_n} to remove${X}"
  else
    [ "$move_n" -gt 0 ] && absent_summary=" · ${Y}${move_n} to retire to _retained/${X}"
    [ "$attic_n" -gt 0 ] && absent_summary="${absent_summary} · ${D}${attic_n} in _retained/${X}"
  fi
fi

say "  ${B}Changes:${X} ${G}${new} new${X} · ${BL}${changed} updated${X} · ${D}${unchanged} unchanged${X}$( [ "$reused" -gt 0 ] && printf " · ${G}%s reused locally%s" "$reused" "$X" )${absent_summary}"
# Installed bytes are what the tree keeps (decoded size for zstd rows); each
# in-flight zstd transport temp coexists with its decoded output until install.
transport_peak_bytes=$(awk -F '\t' '$1!="reused-local" && $7=="zstd" { print $3 }' "$TODO" |
  sort -rn | awk -v jobs="$JOBS" 'NR<=jobs {s+=$1} END {printf "%.0f",s}')
# Binding needs a separate logical copy. Default retention may also copy
# retired bytes before publication to avoid moving a leased bundle.
extra_bytes=0
if [ "$PRUNE" -eq 0 ]; then
  retired_bytes=$(awk -F '\t' 'FILENAME == ARGV[1] {retire[$1]=1; next} $4 !~ /^_retained\// && ($4 in retire) {s += $1} END {printf "%.0f", s}' "$PRUNES" "$LOCAL_INDEX")
  extra_bytes=$((extra_bytes + retired_bytes))
fi
NEED_KB=$(awk "BEGIN{printf \"%.0f\", (${install_bytes}+${local_reuse_bytes}+${transport_peak_bytes}+${extra_bytes})/1024*1.1}")
FREE_KB=$(df -Pk "$SPACE_ROOT" | awk 'NR==2{print $4}')
lab_bytes=$(awk -F '\t' '$1!="reused-local" && $6 ~ /^labs\// {s+=$3} END {printf "%.0f",s}' "$TODO")
if [ "$ONLY" != lab ] && [ "$EXCLUDE" != results ]; then
  say "  Report, evidence and sources: $(human "$((total_xfer - lab_bytes))") to download"
fi
if [ "$ONLY" != results ] && [ "$EXCLUDE" != lab ]; then
  assays=$(awk -F '\t' 'split($5,a,"/")>=3 && a[1]=="labs" {
    if (!seen[a[2]]++) { printf "%s%s", sep, a[2]; sep=", " }
  }' "$VERIFIED") || exit 1
  if [ -n "$assays" ]; then
    say "  Original reads ($assays): $(human "$lab_bytes") to download"
  else
    say "  Original reads: unavailable. No lab files listed."
  fi
else
  say "  Original reads: skipped"
fi
say "  Already verified here: $(human "$((verified_local + local_reuse_bytes))")"
say "  Estimated additional space: $(human "$((NEED_KB * 1024))") · Available: $(human "$((FREE_KB * 1024))")"
say "  ${B}Transfer:${X} $(human "$total_xfer") ${B}→${X} ${DEST_ABS}"
log_event "preview new=${new} updated=${changed} unchanged=${unchanged} reused=${reused} absent_remotely=${prune_n} prune=${PRUNE} transfer_bytes=${total_xfer} zstd_transport_files=${encoded_downloads}"
if [ "$DRYRUN" -eq 1 ]; then
  [ "$reused" -gt 0 ] && {
    say "\n  ${D}would reuse ${reused} local file(s):${X}"
    awk -F '\t' -v limit=25 '
      $1 == "reused-local" { count++; if (count <= limit) print "    " $6 " <- " $10 }
      END { if (count > limit) printf "    … %d more files\n", count - limit }
    ' "$TODO"
  }
  download_count=$((new + changed - reused))
  [ "$download_count" -gt 0 ] && {
    say "\n  ${D}would download ${download_count} file(s):${X}"
    awk -F '\t' -v limit=25 '
      $1 != "reused-local" { count++; if (count <= limit) print "    " $1 "\t" $6 }
      END { if (count > limit) printf "    … %d more files\n", count - limit }
    ' "$TODO"
  }
  [ "$prune_n" -gt 0 ] && {
    if [ "$PRUNE" -eq 1 ]; then
      say "\n  ${D}would remove ${prune_n} previously managed file(s):${X}"
    else
      say "\n  ${D}would retire ${move_n} file(s) no longer in the active snapshot to _retained/ (${attic_n} already there):${X}"
    fi
    awk -v limit=25 '
      { if (NR <= limit) print "    " $0 }
      END { if (NR > limit) printf "    … %d more files\n", NR - limit }
    ' "$PRUNES"
    [ "$PRUNE" -eq 1 ] || say "    ${D}(pass --prune to delete them instead)${X}"
  }
  if [ -f "$CONTROL_DIR/plan-meta.json" ]; then
    say "\n  ${D}would refresh START_HERE.md and donor_report.txt${X}"
  fi
  say "\n  ${D}(dry run — no donor files changed)${X}\n"
  log_event "finish status=dry-run"
  exit 0
fi

confirmation_required=0
if [ -s "$TODO" ] || [ "$move_n" -gt 0 ] || { [ "$PRUNE" -eq 1 ] && [ "$prune_n" -gt 0 ]; }; then
  confirmation_required=1
elif { [ "$COMMAND" = "setup" ] || { [ "$COMMAND" = "sync" ] && [ -n "$ONLY$EXCLUDE" ]; }; } \
  && [ "$ASSUME_YES" -eq 0 ] && [ "$FILTER_EXPLICIT" -eq 0 ] \
  && [ -t 0 ] && [ -t 1 ]; then
  confirmation_required=1
fi
if [ -n "$ENROLL" ] && [ "$SETUP_REPEATED" -eq 0 ] && [ -z "$ONLY$EXCLUDE" ] && [ -n "${assays:-}" ]; then
  if [ "${FREE_KB:-0}" -lt "$NEED_KB" ]; then
    echo "  Not enough free disk space. Restart to choose another folder."
    printf "  [R] Results only  [Enter] Cancel  "
    read -r answer || answer=""
    [ "$answer" = r ] || [ "$answer" = R ] || exit 1
  else
    printf "  [Enter] Download everything  [R] Results only  [N] Cancel  "
    read -r answer || answer=n
  fi
  case "$answer" in
    r|R)
      trap - EXIT
      cleanup
      exec "$BASH" "$0" resume-results "$DEST_ABS" ;;
    ""|y|Y) confirmation_required=0 ;;
    *) say "  Cancelled. Access saved. Run genome-sync to resume."; exit 0 ;;
  esac
fi
if [ "${FREE_KB:-0}" -lt "$NEED_KB" ]; then
  less=""; [ "$transport_peak_bytes" -gt "$max_encoded_stored" ] && less=" With --jobs 1 it needs less."
  say "\n${R}  Not enough free disk space. This sync needs $(human "$((NEED_KB * 1024))") and $(human "$((FREE_KB * 1024))") is free.${less}${X}"
  exit 1
fi
if [ "$confirmation_required" -eq 1 ] && ! confirm "  Apply this verified update?"; then
  report_closed || say "\n  No files changed."
  log_event "finish status=cancelled"
  exit 0
fi

FREE_KB=$(df -Pk "$SPACE_ROOT" | awk 'NR==2{print $4}')
if [ "${FREE_KB:-0}" -lt "$NEED_KB" ]; then
  say "  Not enough free disk space. Run genome-sync again to refresh the estimate."
  exit 1
fi

# One download worker: capture a single object into its own private temp under
# $TEMP_ROOT and publish an atomic status file in $PREFETCH_DIR. Runs inside a
# worker subshell. A worker NEVER calls fs_guard install, never writes $HASHES,
# and never touches the destination tree — it writes only inside $TEMP_ROOT (the
# object bytes) and $PREFETCH_DIR under CONTROL_DIR (status/log bookkeeping).
prefetch_fetch_one() {
  local prefetch_index="$1" prefetch_key="$2"
  local prefetch_temp prefetch_log prefetch_status_partial prefetch_status_final
  prefetch_status_final="${PREFETCH_DIR}/${prefetch_index}.status"
  prefetch_status_partial="${PREFETCH_DIR}/${prefetch_index}.status.partial"
  prefetch_log="${PREFETCH_DIR}/${prefetch_index}.log"
  # Object bytes must land under TEMP_ROOT (same filesystem as the destination)
  # so the serial consumer's fs_guard hash/install path is unchanged; only the
  # FIFO, status, log, and pid bookkeeping live in CONTROL_DIR (off the dest
  # tree, so validate-tree never sees the non-regular FIFO).
  if ! prefetch_temp="$(mktemp "${TEMP_ROOT}/object.XXXXXX")"; then
    printf 'FAIL\t\n' > "$prefetch_status_partial"
    mv -f "$prefetch_status_partial" "$prefetch_status_final"
    return
  fi
  chmod 600 "$prefetch_temp"
  # The download runs as a background child so this worker can kill it on TERM.
  # Killing the worker subshell alone is not enough: b2 is reparented and keeps
  # running, which leaks a download process past genome-sync's own termination.
  local prefetch_download_pid=""
  trap 'if [ -n "$prefetch_download_pid" ]; then kill -TERM "$prefetch_download_pid" 2>/dev/null; fi; exit 143' HUP INT TERM
  "${B2_RUN[@]}" file download --no-progress \
    --max-download-streams-per-file "$MAX_STREAMS_PER_FILE" \
    "b2://${BUCKET}/${prefetch_key}" "$prefetch_temp" > "$prefetch_log" 2>&1 &
  prefetch_download_pid=$!
  # Recorded too, so the parent's teardown can reach the child directly even if
  # this worker never gets to run its trap.
  printf '%s\n' "$prefetch_download_pid" >> "$PREFETCH_PIDS"
  if wait "$prefetch_download_pid"; then
    printf 'OK\t%s\n' "$prefetch_temp" > "$prefetch_status_partial"
  else
    printf 'FAIL\t%s\n' "$prefetch_temp" > "$prefetch_status_partial"
  fi
  trap - HUP INT TERM
  # The rename is the ready signal: the consumer only ever sees a complete status.
  mv -f "$prefetch_status_partial" "$prefetch_status_final"
}

# Launch the bounded-concurrency producer. It walks $TODO in the same order the
# consumer does and, for every download item (state != reused-local), acquires
# one of $JOBS slots from the token FIFO (fd 9) before spawning a worker. The
# consumer returns a token only AFTER it installs the item, so at most $JOBS
# objects are ever outstanding on disk — prefetch depth is coupled to
# consumption and cannot materialize the whole snapshot in $TEMP_ROOT.
start_prefetch() {
  PREFETCH_DIR="${CONTROL_DIR}/prefetch"
  mkdir -p "$PREFETCH_DIR"
  chmod 700 "$PREFETCH_DIR"
  PREFETCH_PIDS="${PREFETCH_DIR}/worker.pids"
  : > "$PREFETCH_PIDS"
  PREFETCH_SLOTS_FIFO="${PREFETCH_DIR}/prefetch.slots"
  mkfifo "$PREFETCH_SLOTS_FIFO"
  exec 9<>"$PREFETCH_SLOTS_FIFO"
  local slot_token=0
  while [ "$slot_token" -lt "$JOBS" ]; do
    printf '\n' >&9
    slot_token=$((slot_token + 1))
  done
  (
    exec 8>&- 2>/dev/null || true
    trap - EXIT HUP INT TERM
    producer_index=0
    while IFS=$'\t' read -r state remote_sha1 size expected_sha256 key relative encoding logical_size logical_sha256 reuse_source; do
      producer_index=$((producer_index + 1))
      if [ "$state" = "reused-local" ] && [ -n "$reuse_source" ]; then
        continue
      fi
      IFS= read -r producer_slot <&9 || break
      (
        trap - EXIT HUP INT TERM
        prefetch_fetch_one "$producer_index" "$key"
      ) &
      printf '%s\n' "$!" >> "$PREFETCH_PIDS"
    done < "$TODO"
    wait
  ) &
  PREFETCH_PRODUCER_PID=$!
}

# Consumer-side wait for one prefetched item; sets PREFETCH_RESULT/PREFETCH_TEMP.
# Fail-closed if the producer exits without ever publishing a status.
wait_for_prefetch() {
  local prefetch_index="$1"
  local prefetch_status="${PREFETCH_DIR}/${prefetch_index}.status"
  while [ ! -f "$prefetch_status" ]; do
    if [ -n "$PREFETCH_PRODUCER_PID" ] && ! kill -0 "$PREFETCH_PRODUCER_PID" 2>/dev/null; then
      [ -f "$prefetch_status" ] && break
      PREFETCH_RESULT="FAIL"; PREFETCH_TEMP=""
      return 0
    fi
    render_progress "$completed_work" "$total_work" "$item_index" "$item_count" "$(progress_subject "$relative")"
    sleep 0.2
  done
  IFS=$'\t' read -r PREFETCH_RESULT PREFETCH_TEMP < "$prefetch_status"
}

if [ "$reused" -gt 0 ]; then
  sync_bridge reuse "$DEST_ABS" "$CONTROL_DIR" || exit 1
fi
if [ -s "$TODO" ]; then
  hr; say "  ${B}${BL}Synchronizing…${X}"
  item_index=0; item_count=$(wc -l < "$TODO" | tr -d ' ')
  completed_work=0; total_work=$((total_xfer + local_reuse_bytes))
  PREFETCH_RESULT=""; PREFETCH_TEMP=""
  [ "$JOBS" -gt 1 ] && start_prefetch
  while IFS=$'\t' read -r state remote_sha1 size expected_sha256 key relative encoding logical_size logical_sha256 reuse_source; do
    item_index=$((item_index + 1))
    if [ ! -t 1 ]; then
      say "  ${B}▸${X} [${item_index}/${item_count}] ${relative} ${D}($(human "$size"), ${state})${X}"
    fi
    log_event "file start index=${item_index}/${item_count} state=${state} bytes=${size} path=${relative}"
    # A prefetched item mirrors the producer's skip rule exactly, so token
    # acquire (producer) and release (consumer) stay balanced.
    item_prefetched=0
    if [ "$JOBS" -gt 1 ]; then
      if [ "$state" = "reused-local" ] && [ -n "$reuse_source" ]; then
        item_prefetched=0
      else
        item_prefetched=1
      fi
    fi
    observed=""
    item_reused=0
    if [ "$item_prefetched" -eq 1 ]; then
      render_progress "$completed_work" "$total_work" "$item_index" "$item_count" "$(progress_subject "$relative")"
      wait_for_prefetch "$item_index"
      if [ "$PREFETCH_RESULT" != "OK" ]; then
        progress_newline
        say "\n${R}  Download failed on ${relative}; existing file was not replaced.${X}"
        tail -20 "${PREFETCH_DIR}/${item_index}.log" 2>/dev/null >&2
        exit 1
      fi
      temporary="$PREFETCH_TEMP"
      temp_relative="${temporary#"${DEST_ABS}"/}"
      observed="$(fs_guard hash "$temp_relative")" || exit 1
    else
      temporary="$(mktemp "${TEMP_ROOT}/object.XXXXXX")" || exit 1
      chmod 600 "$temporary"
      temp_relative="${temporary#"${DEST_ABS}"/}"
      if [ "$state" = "reused-local" ] && [ -n "$reuse_source" ]; then
        if [[ "$reuse_source" == .genome-sync/staged-labs/* ]] && [[ "$relative" == labs/* ]]; then
          if observed="$(fs_guard hash "$reuse_source")"; then
            rm -f -- "$temporary" || true
            temporary="${DEST_ABS}/${reuse_source}"
          else
            observed=""
          fi
        else
          observed="$(fs_guard copy "$reuse_source" "$temporary")" || observed=""
        fi
        if [ -n "$observed" ]; then
          IFS=$'\t' read -r observed_size observed_sha1 observed_sha256 <<EOF
$observed
EOF
          # Reused bytes are what will sit on disk. A zstd row compares them with
          # its logical identity only; its stored transport object is never fetched.
          reuse_matches=1
          if [ "$encoding" = "zstd" ]; then
            if [ "$observed_size" != "$logical_size" ] || [ "$observed_sha256" != "$logical_sha256" ]; then
              reuse_matches=0
            fi
          elif [ "$observed_size" != "$size" ] \
            || { [ "$remote_sha1" != "unverified" ] && [ "$observed_sha1" != "$remote_sha1" ]; } \
            || [ "$observed_sha256" != "$expected_sha256" ]; then
            reuse_matches=0
          fi
          if [ "$reuse_matches" -eq 0 ]; then
            progress_newline
            say "  ${Y}A local copy changed. Run genome-sync again for a new estimate.${X}"
            exit 1
          else
            item_reused=1
            [ ! -t 1 ] && say "    ${D}reused verified local content from ${reuse_source}${X}"
          fi
        else
          progress_newline
          say "  ${Y}A local copy is unavailable. Run genome-sync again for a new estimate.${X}"
          exit 1
        fi
      fi
      if [ -z "$observed" ]; then
        download_return_code=0
        download_log="${TEMP_ROOT}/b2-download.log"
        if [ -t 1 ]; then
          "${B2_RUN[@]}" file download --no-progress \
            --max-download-streams-per-file "$MAX_STREAMS_PER_FILE" \
            "b2://${BUCKET}/${key}" "$temporary" \
            8>&- > "$download_log" 2>&1 &
          download_process_id=$!
          while kill -0 "$download_process_id" 2>/dev/null; do
            partial_bytes=$(wc -c < "$temporary" | tr -d ' ')
            render_progress "$((completed_work + partial_bytes))" "$total_work" \
              "$item_index" "$item_count" "$(progress_subject "$relative")"
            sleep 1
          done
          wait "$download_process_id" || download_return_code=$?
          download_process_id=""
        else
          "${B2_RUN[@]}" file download --no-progress \
            --max-download-streams-per-file "$MAX_STREAMS_PER_FILE" \
            "b2://${BUCKET}/${key}" "$temporary" \
            > "$download_log" 2>&1 \
            || download_return_code=$?
        fi
        if [ "$download_return_code" -ne 0 ]; then
          progress_newline
          say "\n${R}  Download failed on ${relative}; existing file was not replaced.${X}"
          tail -20 "$download_log" >&2
          exit 1
        fi
        observed="$(fs_guard hash "$temp_relative")" || exit 1
      fi
    fi
    IFS=$'\t' read -r observed_size observed_sha1 observed_sha256 <<EOF
$observed
EOF
    install_temporary="$temporary"
    transport_temporary=""
    item_work="$size"
    if [ "$item_reused" -eq 1 ] && [ "$encoding" = "zstd" ]; then
      # Already verified above against the logical identity of the decoded file.
      proof="activated_plan_logical_sha256_verified"
      item_work="$logical_size"
    else
      if [ "$observed_size" != "$size" ]; then
        say "${R}download size mismatch for ${relative}${X}"; exit 1
      fi
      if [ "$remote_sha1" != "unverified" ] && [ "$observed_sha1" != "$remote_sha1" ]; then
        say "${R}download SHA-1 mismatch for ${relative}${X}"; exit 1
      fi
      if [ "$observed_sha256" != "$expected_sha256" ]; then
        say "${R}download SHA-256 violates activated plan for ${relative}${X}"; exit 1
      fi
      if [ "$encoding" = "zstd" ]; then
        # The verified stored object is a zstd transport encoding: decode it into
        # a second private temp (capped at the logical size), then hold the decoded
        # bytes to the activated logical size and SHA-256 before anything installs.
        decoded_temporary="$(mktemp "${TEMP_ROOT}/decoded.XXXXXX")" || exit 1
        chmod 600 "$decoded_temporary"
        if ! decoded="$(fs_guard decode "$temp_relative" "$decoded_temporary" "$logical_size")"; then
          progress_newline
          say "${R}zstd transport object failed to decode for ${relative}; existing file was not replaced.${X}"
          exit 1
        fi
        IFS=$'\t' read -r observed_size observed_sha1 observed_sha256 <<EOF
$decoded
EOF
        if [ "$observed_size" != "$logical_size" ]; then
          say "${R}decoded size mismatch for ${relative}${X}"; exit 1
        fi
        if [ "$observed_sha256" != "$logical_sha256" ]; then
          say "${R}decoded SHA-256 violates activated plan for ${relative}${X}"; exit 1
        fi
        install_temporary="$decoded_temporary"
        transport_temporary="$temporary"
        proof="activated_plan_zstd_decoded_sha256_verified"
        log_event "file decode encoding=zstd stored_bytes=${size} logical_bytes=${observed_size} path=${relative}"
      else
        proof="activated_plan_sha256_verified"
      fi
    fi
    # install reopens every target component without following links.
    # Whole-tree checks bracket the transfer, avoiding a tree walk per file.
    case "${state}:${relative}" in
      # Updated lab files stay in TEMP_ROOT so .old backups live beside them; new labs stage durably
      # in .genome-sync/staged-labs/ so interrupted multi-file transfers resume without re-downloading.
      updated*:labs/*) append "$CONTROL_DIR/replacements.tsv" '%s\t%s\n' "$relative" "$install_temporary" ;;
      *:labs/*)
        if [[ "$install_temporary" == "${DEST_ABS}/.genome-sync/staged-labs/"* ]]; then
          append "$CONTROL_DIR/replacements.tsv" '%s\t%s\n' "$relative" "$install_temporary"
        else
          staged_lab_rel=".genome-sync/staged-labs/${observed_sha256}.${item_index}"
          fs_guard install "$staged_lab_rel" "$install_temporary" || exit 1
          append "$CONTROL_DIR/replacements.tsv" '%s\t%s\n' "$relative" "${DEST_ABS}/${staged_lab_rel}"
        fi ;;
      *) fs_guard install "$relative" "$install_temporary" || exit 1 ;;
    esac
    [ -n "$transport_temporary" ] && { rm -f -- "$transport_temporary" || exit 1; }
    if [ "$encoding" = "zstd" ]; then
      # Recorded as what is on disk: the decoded size and digest, with no remote
      # SHA-1 (the manifest step attaches the stored transport identity).
      append "$HASHES" '%s\t%s\t%s\t%s\t%s\n' "$relative" "$observed_size" "unverified" "$observed_sha256" "$proof"
    else
      append "$HASHES" '%s\t%s\t%s\t%s\t%s\n' "$relative" "$size" "$remote_sha1" "$observed_sha256" "$proof"
    fi
    completed_work=$((completed_work + item_work))
    render_progress "$completed_work" "$total_work" "$item_index" "$item_count" "$(progress_subject "$relative")"
    log_event "file finish index=${item_index}/${item_count} bytes=${size} path=${relative} proof=${proof}"
    # Return the pipeline slot only now, after the item is verified and installed,
    # so the producer never runs more than $JOBS objects ahead of consumption.
    [ "$item_prefetched" -eq 1 ] && printf '\n' >&9
  done < "$TODO"
  progress_newline
  if [ "$JOBS" -gt 1 ]; then
    wait "$PREFETCH_PRODUCER_PID" 2>/dev/null || true
    PREFETCH_PRODUCER_PID=""
    exec 9>&-
  fi
fi

fs_guard validate-tree || exit 1
list_remote || { say "${R}Could not recheck package currency; local activation withheld.${X}"; exit 1; }
sync_bridge activate "$RAWJSON" "$DONOR" "$BUCKET" "$CONTROL_DIR" "$B2_VERSION" "$DEST_ABS" "$CLIENT_SRC" "$PRUNE" || exit 1

save_setup_state

log_event "finish status=success manifest=${DEST_ABS}/${MANIFEST}"
persist_log || { say "${Y}  Sync succeeded, but the local log could not be saved.${X}"; }
say "\n${G}${B}  ✓ Sync complete.${X}"
say "  ${B}Folder:${X}   ${DEST_ABS}"
if [ "$ONLY" = lab ] || [ "$EXCLUDE" = results ]; then
  say "  Only original reads checked. Run genome-sync sync --only results to check for corrections."
elif [ -t 1 ]; then
  "${PY[@]}" -I -m genome_sync.summary "$DEST_ABS" "$DONOR" || exit 1
fi
