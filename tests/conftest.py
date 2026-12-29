from __future__ import annotations

import atexit
import ctypes
import errno
import fcntl
import functools
import hashlib
import json
import os
import select
import shlex
import shutil
import stat
import sys
import tempfile
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path

import pytest

SETUP_KEYS = {
    "B2_APPLICATION_KEY_ID": "setup-key-id",
    "B2_APPLICATION_KEY": "setup-application-key",
}

SEEDS = pytest.StashKey[tuple[Path, str]]()
WORKER_SEEDS = pytest.StashKey[Path]()
FAKES = pytest.StashKey[Path]()
CLEAN_EXIT = pytest.StashKey[bool]()

_ACTIVE_CONFIG: pytest.Config | None = None
_FALLBACK_FAKES: Path | None = None
_IN_PYTEST = False
_CLEAN_PYTEST_EXIT = False


def pytest_configure(config: pytest.Config) -> None:
    global _ACTIVE_CONFIG, _IN_PYTEST, _CLEAN_PYTEST_EXIT
    _ACTIVE_CONFIG = config
    _IN_PYTEST = True
    _CLEAN_PYTEST_EXIT = False


@pytest.hookimpl(optionalhook=True)
def pytest_configure_node(node) -> None:
    """Give local popen xdist workers a per-run UUID seed directory under the controller's basetemp."""
    config = node.config
    if getattr(config.option, "collectonly", False):
        return
    gateway = getattr(node, "gateway", None)
    spec = getattr(gateway, "spec", None)
    if not getattr(spec, "popen", False):
        return
    factory = getattr(config, "_tmp_path_factory", None)
    if factory is None:
        return
    stash = config.stash
    if SEEDS not in stash:
        token = uuid.uuid4().hex
        folder = factory.mktemp(f"seeds-{token}", numbered=False)
        (folder / ".run-token").write_text(token, encoding="utf-8")
        stash[SEEDS] = (folder, token)
    folder, token = stash[SEEDS]
    node.workerinput["gs_seed_root"] = str(folder)
    node.workerinput["gs_seed_token"] = token


def pytest_sessionfinish(session: pytest.Session, exitstatus: int | pytest.ExitCode) -> None:
    global _CLEAN_PYTEST_EXIT
    passed = session.testsfailed == 0 and exitstatus in (
        pytest.ExitCode.OK,
        pytest.ExitCode.NO_TESTS_COLLECTED,
    )
    session.config.stash[CLEAN_EXIT] = passed
    _CLEAN_PYTEST_EXIT = passed


def pytest_unconfigure(config: pytest.Config) -> None:
    global _ACTIVE_CONFIG
    if config.stash.get(CLEAN_EXIT, False):
        if SEEDS in config.stash:
            shutil.rmtree(config.stash[SEEDS][0], ignore_errors=True)
        if WORKER_SEEDS in config.stash:
            shutil.rmtree(config.stash[WORKER_SEEDS], ignore_errors=True)
    if _ACTIVE_CONFIG is config:
        _ACTIVE_CONFIG = None


@dataclass(frozen=True)
class FakeGenomeSync:
    command: Path
    destination: Path
    environment: dict[str, str] = field(repr=False)
    config_file: Path
    donor: str
    payloads: dict[str, bytes]


def _write_executable(path: Path, content: str) -> None:
    path.write_text(content, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR)


FAKE_B2 = """import hashlib
import json
import os
import shutil
import sys
from pathlib import Path

BUCKET_PREFIX = "b2://computational-genomics/"


def exact_path(root: Path, key: str) -> Path | None:
    current = root
    for part in key.split("/"):
        try:
            entries = os.listdir(current)
        except OSError:
            return None
        if part not in entries:
            return None
        current = current / part
    return current


def parse_bucket_key(uri: str, *, allow_trailing_slash: bool) -> str:
    if not uri.startswith(BUCKET_PREFIX):
        raise SystemExit("fake uvx received the wrong bucket")
    raw = uri.removeprefix(BUCKET_PREFIX)
    key = raw[:-1] if allow_trailing_slash and raw.endswith("/") else raw
    # B2 compares keys as text. A folder would treat "a//b" and "a/./b" as "a/b".
    if not key or {"", ".", ".."} & set(key.split("/")):
        raise SystemExit(f"fake B2 has no object with the key {raw!r}")
    return key


arguments = sys.argv[1:]
try:
    b2_index = arguments.index("b2")
except ValueError:
    raise SystemExit("fake uvx expected b2")
arguments = arguments[b2_index + 1 :]
remote_root = Path(os.environ["FAKE_B2_ROOT"])


def pause(folder):
    ready = Path(folder) / "ready"
    if ready.exists():
        with ready.open("wb") as signal:
            ready.unlink()
            signal.write(b"1")
        with (Path(folder) / "resume").open("rb") as reply:
            reply.read(1)


if arguments == ["account", "authorize"]:
    raise SystemExit(0)
if arguments[:3] == ["ls", "--recursive", "--json"] and len(arguments) == 4:
    key_prefix = parse_bucket_key(arguments[3], allow_trailing_slash=True)
    base = exact_path(remote_root, key_prefix)
    rows = []
    if base is not None and base.is_dir():
        for path in sorted(base.rglob("*")):
            if not path.is_file():
                continue
            checksum = hashlib.sha1(usedforsecurity=False)
            with path.open("rb") as source:
                for chunk in iter(lambda: source.read(1024 * 1024), b""):
                    checksum.update(chunk)
            relative = path.relative_to(remote_root).as_posix()
            rows.append(
                {
                    "fileName": relative,
                    "size": path.stat().st_size,
                    "contentSha1": checksum.hexdigest(),
                }
            )
    # Simulate distinct B2 keys even on case-insensitive local filesystems.
    rows.extend(json.loads(os.environ.get("FAKE_B2_EXTRA_ROWS", "[]")))
    if stall := os.environ.get("FAKE_B2_AFTER_LIST"):
        pause(stall)
    if base is not None and (late := os.environ.get("FAKE_B2_NOTICE_AFTER_LIST")) and Path(late).exists():
        Path(late).rename(base / "results/shortread/_WITHDRAWN.json")
    if os.environ.get("FAKE_B2_PARTIAL"):
        print(json.dumps([r for r in rows if r["fileName"].endswith("_WITHDRAWN.json")]))
        raise SystemExit(9)
    print(json.dumps(rows, sort_keys=True, separators=(",", ":")))
    raise SystemExit(0)
if arguments[:2] == ["file", "download"] and len(arguments) >= 4:
    source_uri, destination = arguments[-2:]
    key = parse_bucket_key(source_uri, allow_trailing_slash=False)
    if log := os.environ.get("FAKE_B2_DOWNLOAD_LOG"):
        with open(log, "a") as handle:
            print(key, file=handle)
    if (stall := os.environ.get("FAKE_B2_STALL")) and key.endswith("stage_a/result.tsv"):
        pause(stall)
    failure_suffix = os.environ.get("FAKE_B2_FAIL_DOWNLOAD_SUFFIX", "")
    if failure_suffix and key.endswith(failure_suffix):
        print("injected fake B2 download failure", file=sys.stderr)
        raise SystemExit(9)
    if key == os.environ.get("FAKE_B2_SPARSE_PATH"):
        [row] = json.loads(os.environ["FAKE_B2_EXTRA_ROWS"])
        with open(destination, "wb") as stream:
            stream.truncate(row["size"])
            if os.environ["FAKE_B2_SPARSE_DAMAGE"] == "1":
                stream.write(b"X")
        source = remote_root / key
    else:
        source = exact_path(remote_root, key)
        if source is None or not source.is_file():
            raise SystemExit(f"fake B2 has no object with the key {key!r}")
        shutil.copyfile(source, destination)
    late_currency = os.environ.get("FAKE_B2_CURRENCY_ON_RESULT_DOWNLOAD")
    if late_currency and key.endswith("stage_a/result.tsv"):
        shutil.copyfile(late_currency, source.parent.parent / "_currency.json")
    late_notice = os.environ.get("FAKE_B2_WITHDRAWAL_ON_RESULT_DOWNLOAD")
    if late_notice and key.endswith("stage_a/result.tsv"):
        shutil.copyfile(late_notice, source.parent.parent / "_WITHDRAWN.json")
    raise SystemExit(0)
raise SystemExit(f"unsupported fake b2 invocation: {arguments!r}")
"""

# A sync calls B2 about twenty times. Starting Python for each plain copy took longer than the
# client's own work. Bash serves plain authorize and exact-case downloads; any FAKE_B2_ hook,
# listing, wrong bucket, malformed path, or case mismatch falls through to b2.py.
FAKE_UVX = """#!/bin/bash
_exact_file() {
  local cur="$1" key="$2" seg entry found
  while [ "${cur%/}" != "$cur" ]; do cur="${cur%/}"; done
  local IFS=/
  shopt -s nullglob dotglob
  set -f
  local parts=($key)
  set +f
  for seg in "${parts[@]}"; do
    found=0
    for entry in "$cur"/*; do
      if [ "$entry" = "$cur/$seg" ]; then
        found=1
        break
      fi
    done
    [ "$found" -eq 1 ] || return 1
    cur="$cur/$seg"
  done
  [ -f "$cur" ]
}
while [ $# -gt 0 ] && [ "$1" != b2 ]; do shift; done
if [ "$1" = b2 ] && [ "${!FAKE_B2_*}" = FAKE_B2_ROOT ] && [ -n "${FAKE_B2_ROOT:-}" ]; then
  if [ "$2" = account ] && [ "$3" = authorize ] && [ $# -eq 3 ]; then
    exit 0
  elif [ "$2" = file ] && [ "$3" = download ] && [ $# -ge 5 ]; then
    source="${@: -2:1}"
    dest="${@: -1:1}"
    key="${source#b2://computational-genomics/}"
    if [ "$key" != "$source" ]; then
      case "/$key/" in
        *//*|*/./*|*/../*) ;;
        *)
          root="$FAKE_B2_ROOT"
          while [ "${root%/}" != "$root" ]; do root="${root%/}"; done
          if _exact_file "$root" "$key"; then
            exec /bin/cp -- "$root/$key" "$dest"
          fi
          ;;
      esac
    fi
  fi
fi
"""

FAKE_UV = """#!/bin/bash
if [ $# -ge 2 ] && [ "$1" = tool ] && [ "$2" = install ]; then
  root="${FAKE_B2_ROOT:-}"
  while [ "${root%/}" != "$root" ]; do root="${root%/}"; done
  [ -n "$root" ] && touch "${root%/*}/self-update-attempted"
  echo "self-update forbidden in offline tests" >&2
  exit 1
fi
if [ $# -ge 3 ]; then
  case "${@: -3:1}" in
    get) printf 'fake-key-id\\nfake-application-key'; exit 0 ;;
    status) printf 'credential_backend=fake.test\\ncredential_present=true\\n'; exit 0 ;;
    set|delete) exit 0 ;;
  esac
fi
echo "unsupported fake uv invocation: $*" >&2
exit 1
"""

# The client looks five times a second whether a transfer has ended. A fake one ends in milliseconds.
FAKE_SLEEP = """#!/bin/bash
[ "$#" -eq 1 ] && [ "$1" = 0.2 ] && set -- 0.02
exec /bin/sleep "$@"
"""


def _populate_fake_tools(folder: Path) -> Path:
    (folder / "b2.py").write_text(FAKE_B2, encoding="utf-8")
    full_fake = shlex.join([sys.executable, "-I", "-S", str(folder / "b2.py")])
    _write_executable(folder / "uvx", f'{FAKE_UVX}exec {full_fake} "$@"\n')
    _write_executable(folder / "uv", FAKE_UV)
    _write_executable(folder / "sleep", FAKE_SLEEP)
    for path in folder.iterdir():
        # A test that writes through its link must fail instead of changing the fake of its neighbours.
        path.chmod(path.stat().st_mode & ~0o222)
    return folder


def _cleanup_fallback_fakes() -> None:
    if _FALLBACK_FAKES is not None and ((not _IN_PYTEST) or _CLEAN_PYTEST_EXIT):
        shutil.rmtree(_FALLBACK_FAKES, ignore_errors=True)


def _fake_tools() -> Path:
    """Write the fake executables once per worker/session inside basetemp so retained dirs never dangle."""
    global _FALLBACK_FAKES
    config = _ACTIVE_CONFIG
    if config is not None:
        if FAKES in config.stash and config.stash[FAKES].exists():
            return config.stash[FAKES]
        factory = getattr(config, "_tmp_path_factory", None)
        if factory is not None:
            folder = factory.mktemp(f"fake-tools-{uuid.uuid4().hex[:8]}", numbered=False)
            config.stash[FAKES] = _populate_fake_tools(folder)
            return config.stash[FAKES]
    if _FALLBACK_FAKES is None or not _FALLBACK_FAKES.exists():
        folder = Path(tempfile.mkdtemp(prefix="genome-sync-fakes-"))
        _FALLBACK_FAKES = _populate_fake_tools(folder)
        atexit.register(_cleanup_fallback_fakes)
    return _FALLBACK_FAKES


@pytest.fixture(scope="session")
def seed_root(request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Share one per-run UUID seed directory across local workers; isolate remote and serial runs."""
    workerinput = getattr(request.config, "workerinput", None) or {}
    shared = workerinput.get("gs_seed_root")
    token = workerinput.get("gs_seed_token")
    if shared and token:
        candidate = Path(shared)
        try:
            if (candidate / ".run-token").read_text(encoding="utf-8") == token:
                return candidate
        except OSError:
            pass
    folder = tmp_path_factory.mktemp(f"seeds-{uuid.uuid4().hex}", numbered=False)
    request.config.stash[WORKER_SEEDS] = folder
    return folder


def once(seed_root: Path, name: str, build) -> Path:
    """Build one read-only seed per run in the folder that is returned. Every worker shares it and clones it."""
    seed_root.mkdir(parents=True, exist_ok=True)
    root, done = seed_root / name, seed_root / f"{name}.done"
    with (seed_root / f"{name}.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if not done.exists():
            staging = seed_root / f".{name}.tmp-{os.getpid()}-{uuid.uuid4().hex[:8]}"
            staging.mkdir()
            try:
                build(staging)
            except BaseException:
                shutil.rmtree(staging, ignore_errors=True)
                raise
            shutil.rmtree(root, ignore_errors=True)
            staging.rename(root)
            done.touch()
    return root


@functools.cache
def _darwin_clonefile():
    if sys.platform != "darwin":
        return None
    try:
        fn = ctypes.CDLL(None, use_errno=True).clonefile
    except AttributeError:
        return None
    fn.argtypes = (ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint32)
    fn.restype = ctypes.c_int
    return fn


def clone_file(source, target):
    """Copy one file for shutil.copytree. APFS shares the blocks until one side changes."""
    clonefile = _darwin_clonefile()
    if clonefile is not None:
        if clonefile(os.fsencode(source), os.fsencode(target), 0x0002) == 0:  # CLONE_NOOWNERCOPY
            return target
        error = ctypes.get_errno()
        # clonefile never replaces an existing file or crosses filesystems.
        if error not in (errno.EXDEV, errno.ENOTSUP, errno.EOPNOTSUPP, errno.EEXIST, errno.ENOSYS):
            raise OSError(error, os.strerror(error), source, None, target)
    return shutil.copy2(source, target)


def clone(seed: Path, client: FakeGenomeSync, published: str) -> FakeGenomeSync:
    """Give CLIENT the PUBLISHED part of a seed and its own verified rebind at a distinct absolute path."""
    from genome_sync.activation import rebind

    remote = Path(client.environment["FAKE_B2_ROOT"]) / client.donor / published
    shutil.copytree(seed / "remote" / client.donor / published, remote, copy_function=clone_file, dirs_exist_ok=True)
    shutil.copytree(seed / "genome", client.destination, copy_function=clone_file)
    rebind(client.destination)
    return client


def _write_lab_snapshot(
    remote_root: Path,
    donor: str,
    payloads: dict[str, bytes] | None = None,
    *,
    assay: str = "shortread",
) -> dict[str, bytes]:
    """Write (or rewrite) the fake remote lab snapshot for `payloads`, deriving
    the lab manifest and completion marker from them, and dropping any remote
    payload object the new snapshot no longer names."""
    if payloads is None:
        payloads = {
            f"labs/{assay}/payload-{index}.bin": bytes([64 + index]) * size
            for index, size in enumerate((60, 50, 40, 30, 20, 10), start=1)
        }
    objects = []
    for relative, content in sorted(payloads.items()):
        suffix = relative.removeprefix(f"labs/{assay}/")
        objects.append(
            {
                "relative_path": suffix,
                "role": "sequencing_payload",
                "bytes": len(content),
                "sha256": hashlib.sha256(content).hexdigest(),
            }
        )
    lab_manifest = {
        "schema_version": "donor-lab-plan/v1",
        "mode": "lab",
        "disposition": "publish",
        "donor_id": donor,
        "assay_id": assay,
        "sample_id": "sample-001",
        "selected_object_count": len(objects),
        "selected_bytes": sum(len(content) for content in payloads.values()),
        "objects": objects,
    }
    manifest_bytes = (
        json.dumps(lab_manifest, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()
    completion = {
        "schema_version": "donor-lab-completion/v1",
        "sink": "b2",
        "sample_id": "sample-001",
        "plan_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
        "object_count": len(objects),
        "selected_bytes": sum(len(content) for content in payloads.values()),
    }
    all_files = {
        **payloads,
        f"labs/{assay}/lab_manifest.json": manifest_bytes,
        f"labs/{assay}/_COMPLETE.json": (
            json.dumps(completion, sort_keys=True, separators=(",", ":")) + "\n"
        ).encode(),
    }
    donor_root = remote_root / donor
    lab_root = donor_root / "labs" / assay
    if lab_root.is_dir():
        for stale in lab_root.iterdir():
            if stale.is_file() and f"labs/{assay}/{stale.name}" not in all_files:
                stale.unlink()
    for relative, content in all_files.items():
        path = donor_root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    return payloads


@pytest.fixture
def b2_pause(tmp_path):
    """Block one synthetic B2 response until the test releases it."""
    ready, resume = tmp_path / "ready", tmp_path / "resume"
    os.mkfifo(ready)
    os.mkfifo(resume)

    @contextmanager
    def paused():
        with ready.open("r+b", buffering=0) as signal, resume.open("r+b", buffering=0) as reply:
            assert select.select([signal], [], [], 20)[0], "B2 did not reach pause"
            signal.read(1)
            try:
                yield
            finally:
                reply.write(b"1")

    return str(tmp_path), paused


@pytest.fixture
def fake_genome_sync(tmp_path: Path) -> FakeGenomeSync:
    return make_fake_genome_sync(tmp_path)


def make_fake_genome_sync(tmp_path: Path) -> FakeGenomeSync:
    donor = "tester"
    remote_root = tmp_path / "remote"
    payloads = _write_lab_snapshot(remote_root, donor)
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    tools = _fake_tools()
    for name in ("uvx", "uv", "sleep"):
        (fake_bin / name).symlink_to(tools / name)

    project_command = Path(os.environ["VIRTUAL_ENV"]) / "bin" / "genome-sync"
    home = tmp_path / "home"
    home.mkdir()
    config_home = tmp_path / "config"
    state_home = tmp_path / "state"
    environment = os.environ.copy()
    environment.pop("B2_APPLICATION_KEY_ID", None)
    environment.pop("B2_APPLICATION_KEY", None)
    environment.update(
        {
            "PATH": f"{fake_bin}{os.pathsep}{environment['PATH']}",
            "HOME": str(home),
            "XDG_CONFIG_HOME": str(config_home),
            "XDG_STATE_HOME": str(state_home),
            "FAKE_B2_ROOT": str(remote_root),
            "NO_COLOR": "1",
        }
    )
    return FakeGenomeSync(
        command=project_command,
        destination=tmp_path / "genome",
        environment=environment,
        config_file=config_home / "genome-sync" / "config.json",
        donor=donor,
        payloads=payloads,
    )
