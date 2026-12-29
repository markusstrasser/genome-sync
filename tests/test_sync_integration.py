from __future__ import annotations

import dataclasses
import gzip
import hashlib
import json
import os
import re
import shlex
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pexpect
import pytest
from conftest import SETUP_KEYS, FakeGenomeSync, _write_lab_snapshot

from genome_sync.transport import zstd

# A complete transfer can outlast the 15-second wait for one prompt.
TRANSFER_TIMEOUT = 60


def _run(
    client: FakeGenomeSync,
    *arguments: str,
    environment: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    env = client.environment if environment is None else environment
    if environment is None and client.donor in arguments:
        env = {**SETUP_KEYS, **env}
    return subprocess.run(
        [client.command, *arguments],
        env=env,
        text=True,
        capture_output=True,
        check=False,
    )


def _setup(
    client: FakeGenomeSync,
    *extra_arguments: str,
    destination: str | None = None,
) -> subprocess.CompletedProcess[str]:
    completed = _run(
        client,
        "setup",
        "--dest",
        destination if destination is not None else str(client.destination),
        "--only",
        "lab",
        "--yes",
        *extra_arguments,
        client.donor,
    )
    assert completed.returncode == 0, completed.stderr + completed.stdout
    return completed


def _manifest(client: FakeGenomeSync) -> dict[str, Any]:
    return json.loads((client.destination / ".genome-manifest.json").read_text())


@pytest.fixture(scope="session")
def publish(tmp_path_factory):
    from test_native_activation import make_delivery, package

    fixture = make_delivery(tmp_path_factory.mktemp("native-transport"))

    def publish(client, number=1, *, extra=()):
        package(client, fixture, number, extra=extra)

    return publish


def _seed_absent_remote_lab_file(client: FakeGenomeSync, relative: str, content: bytes) -> None:
    """Record a managed lab file locally that the remote snapshot does not carry."""
    path = client.destination / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    manifest_path = client.destination / ".genome-manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["files"][relative] = {
        "size": len(content),
        "remote_sha1": hashlib.sha1(content, usedforsecurity=False).hexdigest(),
        "sha256": hashlib.sha256(content).hexdigest(),
        "proof": "activated_plan_sha256_verified",
    }
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    os.chmod(manifest_path, 0o600)


@pytest.mark.parametrize(
    ("only", "expected"),
    [("results", "results"), ("lab", "lab"), ("", "results and lab")],
)
def test_config_preserves_saved_section_choices(
    fake_genome_sync: FakeGenomeSync,
    only: str,
    expected: str,
) -> None:
    client = fake_genome_sync
    client.destination.mkdir()
    client.config_file.parent.mkdir(parents=True)
    client.config_file.write_text(
        json.dumps(
            {
                "schema_version": "genome-sync-config/v4",
                "donor": client.donor,
                "destination": str(client.destination),
                "only": only,
                "exclude": "",
            }
        )
        + "\n"
    )
    os.chmod(client.config_file, 0o600)

    completed = _run(client, "status")
    assert completed.returncode == 0, completed.stderr + completed.stdout
    assert f"destination={client.destination}" in completed.stdout
    assert f"default_selection={expected}" in completed.stdout


@pytest.mark.parametrize("schema,only,exclude", [
    ("v2", "lab", ""), ("v3", "lab", ""), ("v4", "", "ensemble"), ("v4", "ensemble", ""),
])
def test_obsolete_config_requires_new_setup(fake_genome_sync, schema, only, exclude):
    client = fake_genome_sync
    client.config_file.parent.mkdir(parents=True)
    client.config_file.write_text(json.dumps({
        "schema_version": f"genome-sync-config/{schema}",
        "donor": client.donor,
        "destination": str(client.destination),
        "only": only,
        "exclude": exclude,
    }))
    client.config_file.chmod(0o600)
    failed = _run(client, "sync", "--yes")
    assert failed.returncode != 0
    assert "unsupported genome-sync config; run genome-sync setup" in failed.stderr
    assert not client.destination.exists()
    _setup(client)
    assert json.loads(client.config_file.read_text())["schema_version"] == "genome-sync-config/v4"
    assert _manifest(client)["materialization"]["complete"] is True


def test_interactive_setup_and_sync_ask_only_for_sections(
    fake_genome_sync: FakeGenomeSync,
) -> None:
    client = fake_genome_sync
    setup = pexpect.spawn(
        str(client.command),
        ["setup", "--dest", str(client.destination), client.donor],
        env={**client.environment, **SETUP_KEYS},
        encoding="utf-8",
        timeout=15,
    )
    setup.expect("Sync results, lab, or both?.*\\[both\\]")
    setup.sendline("lab")
    setup.expect("Apply this verified update?.*\\[Y/n\\]")
    # The section question is the only selection question left: no payload list,
    # no numbered choices, no omit prompt between it and the confirmation.
    assert setup.before is not None
    assert "optional payloads" not in setup.before
    assert "Numbers to omit" not in setup.before
    setup.sendline("y")
    setup.expect(pexpect.EOF, timeout=TRANSFER_TIMEOUT)
    setup.close()
    assert setup.exitstatus == 0

    config = json.loads(client.config_file.read_text())
    assert config["schema_version"] == "genome-sync-config/v4"
    assert config["only"] == "lab"
    assert config["destination"] == str(client.destination)
    assert "omitted_large_paths" not in config
    assert _manifest(client)["materialization"]["complete"] is True

    sync = pexpect.spawn(
        str(client.command),
        [],
        env=client.environment,
        encoding="utf-8",
        timeout=15,
    )
    sync.expect("What should be synced?.*\\[lab only\\]")
    sync.sendline("")
    sync.expect("Apply this verified update?.*\\[Y/n\\]")
    assert sync.before is not None
    assert "optional payloads" not in sync.before
    assert "Numbers to omit" not in sync.before
    sync.sendline("n")
    sync.expect("No files changed")
    sync.expect(pexpect.EOF)
    sync.close()
    assert sync.exitstatus == 0


def test_one_off_run_asks_which_sections_to_sync(
    fake_genome_sync: FakeGenomeSync,
) -> None:
    # A one-off run has no saved configuration. Before this it fell through to
    # "results and lab" and printed that as a fact, committing the donor to both
    # classes — on a real donor, 17.5 GB they were never asked about.
    client = fake_genome_sync
    one_off = pexpect.spawn(
        str(client.command),
        ["--dest", str(client.destination), client.donor],
        env={**client.environment, **SETUP_KEYS},
        encoding="utf-8",
        timeout=15,
    )
    one_off.expect("What should be synced?.*\\[both\\]")
    one_off.sendline("lab")
    one_off.expect("Selection:.*lab only")
    one_off.expect("Apply this verified update?.*\\[Y/n\\]")
    one_off.sendline("y")
    one_off.expect(pexpect.EOF, timeout=TRANSFER_TIMEOUT)
    one_off.close()
    assert one_off.exitstatus == 0

    for relative, content in client.payloads.items():
        assert (client.destination / relative).read_bytes() == content, relative
    assert _manifest(client)["materialization"]["complete"] is True
    # A one-off saves nothing: no config, no stored credential.
    assert not client.config_file.exists()


def test_one_off_honours_an_explicit_section_without_asking(
    fake_genome_sync: FakeGenomeSync,
) -> None:
    client = fake_genome_sync
    one_off = pexpect.spawn(
        str(client.command),
        ["--dest", str(client.destination), "--only", "lab", "--yes", client.donor],
        env={**client.environment, **SETUP_KEYS},
        encoding="utf-8",
        timeout=15,
    )
    one_off.expect(pexpect.EOF, timeout=TRANSFER_TIMEOUT)
    one_off.close()
    assert one_off.exitstatus == 0
    assert one_off.before is not None and "What should be synced?" not in one_off.before


def test_destination_command_rewrites_the_config_without_syncing(
    fake_genome_sync: FakeGenomeSync,
) -> None:
    client = fake_genome_sync
    _setup(client)
    moved = client.destination.parent / "genome-moved"
    moved.mkdir()

    completed = _run(client, "destination", str(moved))
    assert completed.returncode == 0, completed.stderr + completed.stdout
    assert "No files were moved" in completed.stdout
    updated = json.loads(client.config_file.read_text())
    assert updated["schema_version"] == "genome-sync-config/v4"
    assert updated["destination"] == str(moved)
    assert updated["only"] == "lab"
    assert not any(moved.iterdir())


def test_omit_large_is_no_longer_an_option(fake_genome_sync: FakeGenomeSync) -> None:
    client = fake_genome_sync
    completed = _run(client, "sync", "--omit-large", "1", "--yes")
    assert completed.returncode == 1
    assert "unknown option: --omit-large" in completed.stderr


def test_repeated_setup_prefills_and_commits_only_after_confirmation(
    fake_genome_sync: FakeGenomeSync,
) -> None:
    client = fake_genome_sync
    _setup(client)
    original_config = client.config_file.read_bytes()

    repeated = pexpect.spawn(
        str(client.command),
        ["setup", client.donor],
        env={**client.environment, **SETUP_KEYS},
        encoding="utf-8",
        timeout=15,
    )
    repeated.expect("Sync results, lab, or both?.*\\[lab only\\]")
    repeated.sendline("")
    repeated.expect("Save your genome data where?.*" + re.escape(str(client.destination)))
    repeated.sendline("")
    repeated.expect("Apply this verified update?.*\\[Y/n\\]")
    repeated.sendline("n")
    repeated.expect("No files changed")
    repeated.expect(pexpect.EOF)
    repeated.close()
    assert repeated.exitstatus == 0
    assert client.config_file.read_bytes() == original_config

    completed = _run(client, "setup", "--yes", client.donor)
    assert completed.returncode == 0, completed.stderr + completed.stdout
    updated = json.loads(client.config_file.read_text())
    assert updated["schema_version"] == "genome-sync-config/v4"
    assert updated["destination"] == str(client.destination)
    assert updated["only"] == "lab"


def _first_setup_destination(
    client: FakeGenomeSync,
    probes: dict[str, str] | None = None,
    **variables: str,
) -> Path:
    """Dry-run a first `setup --yes` without --dest, with `probes` (executable
    name -> script) first on PATH, and return the destination it would use."""
    probe_bin = client.destination.parent / "os-probes"
    probe_bin.mkdir(exist_ok=True)
    for name, script in (probes or {}).items():
        probe = probe_bin / name
        probe.write_text(script, encoding="utf-8")
        probe.chmod(0o755)
    environment = dict(client.environment, **variables)
    environment.pop("XDG_DOWNLOAD_DIR", None)
    environment["PATH"] = f"{probe_bin}{os.pathsep}{environment['PATH']}"
    probed = dataclasses.replace(client, environment=environment)
    completed = _run(probed, "setup", "--only", "lab", "--yes", "--dry-run", client.donor)
    assert completed.returncode == 0, completed.stderr + completed.stdout
    found = re.search(r"^\s*Destination: (.+)$", completed.stdout, re.MULTILINE)
    assert found, completed.stdout
    return Path(found.group(1))


@pytest.mark.parametrize("has_downloads", [True, False])
def test_first_setup_suggests_the_downloads_folder_else_home(
    fake_genome_sync: FakeGenomeSync,
    has_downloads: bool,
) -> None:
    # Exercise macOS even when the suite runs on WSL2, which always suggests home.
    client = fake_genome_sync
    home = Path(client.environment["HOME"])
    if has_downloads:
        (home / "Downloads").mkdir()
    expected_parent = home / "Downloads" if has_downloads else home
    probes = {"uname": "#!/bin/sh\necho Darwin\n"}
    assert _first_setup_destination(client, probes) == expected_parent / f"{client.donor}-genome"


@pytest.mark.parametrize("source", ["user-dirs.dirs", "xdg-user-dir"])
def test_first_setup_on_linux_follows_a_relocated_xdg_download_folder(
    fake_genome_sync: FakeGenomeSync,
    source: str,
) -> None:
    client = fake_genome_sync
    home = Path(client.environment["HOME"])
    (home / "Downloads").mkdir()
    relocated = home / "Relocated Downloads"
    relocated.mkdir()
    elsewhere = client.destination.parent / "elsewhere" / "Downloads"
    elsewhere.mkdir(parents=True)
    user_dirs = Path(client.environment["XDG_CONFIG_HOME"]) / "user-dirs.dirs"
    user_dirs.parent.mkdir(parents=True, exist_ok=True)
    user_dirs.write_text(
        "# written by xdg-user-dirs-update\n"
        'XDG_DESKTOP_DIR="$HOME/Desktop"\n'
        'XDG_DOWNLOAD_DIR="$HOME/Relocated Downloads"\n',
        encoding="utf-8",
    )
    # xdg-user-dir answers $HOME itself when it has no folder, which must fall
    # through to user-dirs.dirs; a real answer outranks the file.
    answer = '"$HOME"' if source == "user-dirs.dirs" else f"'{elsewhere}'"
    probes = {
        "uname": "#!/bin/sh\necho Linux\n",
        "xdg-user-dir": f"#!/bin/sh\nprintf '%s\\n' {answer}\n",
    }
    expected_parent = relocated if source == "user-dirs.dirs" else elsewhere
    assert _first_setup_destination(client, probes) == expected_parent / f"{client.donor}-genome"


@pytest.mark.parametrize("system", ["MINGW64_NT", "MSYS_NT", "CYGWIN_NT", "Linux"])
def test_windows_shells_and_wsl1_stop_before_setup(fake_genome_sync: FakeGenomeSync, system: str) -> None:
    client = fake_genome_sync
    probe = Path(client.environment["PATH"].split(os.pathsep)[0]) / "uname"
    probe.write_text(f'#!/bin/sh\nif [ "$1" = "-r" ]; then echo 4.4.0-Microsoft; else echo {system}; fi\n')
    probe.chmod(0o755)
    completed = _run(client, "setup", "--yes", "--dry-run", client.donor)
    assert completed.returncode != 0
    assert "WSL2" in completed.stderr
    assert "Destination:" not in completed.stdout


def test_wsl2_prefers_linux_home_and_refuses_windows_mount(fake_genome_sync: FakeGenomeSync) -> None:
    client = fake_genome_sync
    home = Path(client.environment["HOME"])
    (home / "Downloads").mkdir()
    probes = {
        "uname": '#!/bin/sh\nif [ "$1" = "-r" ]; then echo 6.6-microsoft-standard-WSL2; else echo Linux; fi\n',
        "stat": "#!/bin/sh\necho ext2/ext3\n",
    }
    assert _first_setup_destination(client, probes) == home / f"{client.donor}-genome"
    tools = client.destination.parent / "os-probes"
    (tools / "stat").write_text("#!/bin/sh\necho v9fs\n")
    env = dict(client.environment, PATH=f"{tools}{os.pathsep}{client.environment['PATH']}")
    completed = _run(dataclasses.replace(client, environment=env), "setup", "--yes", "--dry-run",
                     "--dest", "/mnt/c/Genome", client.donor)
    assert completed.returncode != 0
    assert "Linux home" in completed.stderr


@pytest.mark.skipif(os.geteuid() == 0, reason="root ignores directory permissions")
@pytest.mark.parametrize(
    "mode",
    [
        # Creating the destination inside a read-only Downloads fails at mkdir.
        pytest.param(0o500, id="read-only-downloads"),
        # Opening Downloads itself fails, as it does after a macOS privacy denial.
        pytest.param(0o000, id="unreadable-downloads"),
    ],
)
def test_denied_destination_explains_itself_without_a_traceback(
    fake_genome_sync: FakeGenomeSync,
    mode: int,
) -> None:
    client = fake_genome_sync
    downloads = Path(client.environment["HOME"]) / "Downloads"
    downloads.mkdir()
    destination = downloads / f"{client.donor}-genome"
    downloads.chmod(mode)
    try:
        completed = _run(client, "setup", "--dest", str(destination), "--only", "lab", "--yes", client.donor)
    finally:
        downloads.chmod(0o700)
    output = completed.stdout + completed.stderr
    assert completed.returncode != 0, output
    assert f"genome-sync could not create {destination}: permission denied." in completed.stderr
    assert (
        f"or choose another folder: genome-sync setup --dest DIR {client.donor}"
        in completed.stderr
    )
    assert "Traceback" not in output
    assert "unsafe recipient path" not in output
    assert not destination.exists()


def test_symlinked_destination_ancestor_is_still_refused_as_unsafe(
    fake_genome_sync: FakeGenomeSync,
) -> None:
    client = fake_genome_sync
    real = client.destination.parent / "real"
    real.mkdir()
    link = client.destination.parent / "link"
    link.symlink_to(real, target_is_directory=True)
    completed = _run(
        client, "setup", "--dest", str(link / "genome"), "--only", "lab", "--yes", client.donor
    )
    assert completed.returncode != 0, completed.stdout + completed.stderr
    assert (
        "unsafe recipient path: destination ancestor is not a real directory: link"
        in completed.stderr
    )
    assert "permission denied" not in completed.stderr
    assert not (real / "genome").exists()


def test_repeated_setup_failure_preserves_saved_configuration(
    fake_genome_sync: FakeGenomeSync,
) -> None:
    client = fake_genome_sync
    _setup(client)
    original_config = client.config_file.read_bytes()
    # Corrupt a landed payload so the next run must re-download exactly it.
    corrupted = client.destination / "labs" / "shortread" / "payload-1.bin"
    corrupted.write_bytes(b"X" * len(client.payloads["labs/shortread/payload-1.bin"]))
    failing_environment = {**client.environment, **SETUP_KEYS}
    failing_environment["FAKE_B2_FAIL_DOWNLOAD_SUFFIX"] = "payload-1.bin"

    completed = subprocess.run(
        [client.command, "setup", "--yes", client.donor],
        env=failing_environment,
        text=True,
        capture_output=True,
        check=False,
    )
    assert completed.returncode == 1
    assert "Download failed on labs/shortread/payload-1.bin" in completed.stdout
    assert client.config_file.read_bytes() == original_config


def test_lab_only_sync_audits_carried_results(fake_genome_sync, publish):
    client = fake_genome_sync
    _setup(client)
    publish(client, extra=[_plain("stage_a/bad", b"bad"), _plain("stage_a/gone", b"gone")])
    assert _sync_results(client).returncode == 0
    prior = _manifest(client)["active_results"][ASSAY]
    path = prior["local_path"]
    bad, gone = f"{path}/stage_a/bad", f"{path}/stage_a/gone"
    (client.destination / bad).chmod(0o600)
    (client.destination / bad).write_bytes(b"BAD")
    (client.destination / gone).unlink()
    completed = _run(client, "sync", "--yes")
    assert completed.returncode == 0, completed.stderr + completed.stdout
    manifest = _manifest(client)
    assert manifest["schema"] == 8
    assert manifest["active_results"][ASSAY] == prior
    assert f"{path}/stage_a/result.tsv" in manifest["files"]
    assert bad not in manifest["files"] and gone not in manifest["files"]
    assert manifest["unavailable_files"][bad]["reason"] == "local_sha256_mismatch"
    assert manifest["unavailable_files"][gone]["reason"] == "missing_local_file"
    assert manifest["materialization"]["complete"] is False
    assert manifest["materialization"]["unavailable_file_count"] == 2
    assert manifest["materialization"]["unavailable_bytes"] == 7

    # Only a results sync can re-verify the missing bundle in a fresh location.
    fixed = _sync_results(client)
    assert fixed.returncode == 0, fixed.stderr + fixed.stdout
    assert _manifest(client)["materialization"]["complete"] is True
    assert _results_dir(client) != client.destination / path
    assert (_results_dir(client) / "stage_a/bad").read_bytes() == b"bad"


RETIRED_RELATIVE = "labs/shortread/retired-payload.bin"
RETIRED_CONTENT = b"retired-lab-payload"


RETIRED_ATTIC = f"_retained/{RETIRED_RELATIVE}"


def test_absent_remote_file_is_retired_to_attic_by_default(
    fake_genome_sync: FakeGenomeSync,
) -> None:
    client = fake_genome_sync
    _setup(client)
    _seed_absent_remote_lab_file(client, RETIRED_RELATIVE, RETIRED_CONTENT)
    retired_path = client.destination / RETIRED_RELATIVE
    attic_path = client.destination / RETIRED_ATTIC

    completed = _run(client, "sync", "--yes")
    assert completed.returncode == 0, completed.stderr + completed.stdout
    assert "1 to retire to _retained/" in completed.stdout
    assert "to remove" not in completed.stdout
    assert not retired_path.exists()
    assert attic_path.read_bytes() == RETIRED_CONTENT
    assert "Never cite _retained/" in (client.destination / "START_HERE.md").read_text()

    manifest = _manifest(client)
    assert manifest["schema"] == 8
    assert RETIRED_RELATIVE not in manifest["files"]
    assert RETIRED_RELATIVE not in manifest["unavailable_files"]
    assert RETIRED_RELATIVE not in manifest["retained_files"]
    retained = manifest["retained_files"][RETIRED_ATTIC]
    assert retained["size"] == len(RETIRED_CONTENT)
    assert retained["sha256"] == hashlib.sha256(RETIRED_CONTENT).hexdigest()
    assert retained["proof"] == "activated_plan_sha256_verified"
    assert retained["reason"] == "absent_from_active_snapshot"
    assert retained["original_path"] == RETIRED_RELATIVE
    assert "START_HERE.md" in manifest["protected_local_paths"]
    assert manifest["materialization"]["retained_file_count"] == 1
    assert manifest["materialization"]["retained_bytes"] == len(RETIRED_CONTENT)
    assert manifest["materialization"]["complete"] is True

    repeated = _run(client, "sync", "--yes")
    assert repeated.returncode == 0, repeated.stderr + repeated.stdout
    assert "1 in _retained/" in repeated.stdout
    assert "to retire" not in repeated.stdout
    assert attic_path.read_bytes() == RETIRED_CONTENT
    assert RETIRED_ATTIC in _manifest(client)["retained_files"]


def test_snapshot_readding_a_retired_file_restores_it_from_the_attic(
    fake_genome_sync: FakeGenomeSync,
) -> None:
    from pathlib import Path as _Path

    from conftest import _write_lab_snapshot

    client = fake_genome_sync
    remote_root = _Path(client.environment["FAKE_B2_ROOT"])
    dropped_relative = min(client.payloads)
    dropped_content = client.payloads[dropped_relative]
    _setup(client)

    shrunken = {
        relative: content
        for relative, content in client.payloads.items()
        if relative != dropped_relative
    }
    _write_lab_snapshot(remote_root, client.donor, shrunken)
    completed = _run(client, "sync", "--yes")
    assert completed.returncode == 0, completed.stderr + completed.stdout
    live_path = client.destination / dropped_relative
    attic_path = client.destination / "_retained" / dropped_relative
    assert not live_path.exists()
    assert attic_path.read_bytes() == dropped_content

    _write_lab_snapshot(remote_root, client.donor, dict(client.payloads))
    restored = _run(client, "sync", "--yes")
    assert restored.returncode == 0, restored.stderr + restored.stdout
    assert "reused" in restored.stdout
    assert live_path.read_bytes() == dropped_content
    manifest = _manifest(client)
    assert dropped_relative in manifest["files"]
    # The attic copy stays retained until an explicit --prune clears it.
    assert f"_retained/{dropped_relative}" in manifest["retained_files"]


def test_prune_removes_file_absent_from_active_snapshot(
    fake_genome_sync: FakeGenomeSync,
) -> None:
    client = fake_genome_sync
    _setup(client)
    _seed_absent_remote_lab_file(client, RETIRED_RELATIVE, RETIRED_CONTENT)
    retired_path = client.destination / RETIRED_RELATIVE

    completed = _run(client, "sync", "--prune", "--yes")
    assert completed.returncode == 0, completed.stderr + completed.stdout
    assert "1 to remove" in completed.stdout
    assert "to retire" not in completed.stdout
    assert not retired_path.exists()

    manifest = _manifest(client)
    assert manifest["retained_files"] == {}
    assert RETIRED_RELATIVE not in manifest["files"]
    assert RETIRED_RELATIVE not in manifest["unavailable_files"]
    assert manifest["materialization"]["retained_file_count"] == 0
    assert manifest["materialization"]["complete"] is True


def test_prune_empties_the_attic_and_keeps_the_active_guide(
    fake_genome_sync: FakeGenomeSync,
) -> None:
    client = fake_genome_sync
    _setup(client)
    _seed_absent_remote_lab_file(client, RETIRED_RELATIVE, RETIRED_CONTENT)

    retained = _run(client, "sync", "--yes")
    assert retained.returncode == 0, retained.stderr + retained.stdout
    attic_path = client.destination / RETIRED_ATTIC
    assert attic_path.is_file()
    assert "Never cite _retained/" in (client.destination / "START_HERE.md").read_text()

    pruned = _run(client, "sync", "--prune", "--yes")
    assert pruned.returncode == 0, pruned.stderr + pruned.stdout
    assert not attic_path.exists()
    assert not (client.destination / "_retained").exists()
    manifest = _manifest(client)
    assert manifest["retained_files"] == {}
    assert (client.destination / "START_HERE.md").is_file()


def test_corrupt_retained_file_is_reported_unavailable(
    fake_genome_sync: FakeGenomeSync,
) -> None:
    client = fake_genome_sync
    _setup(client)
    _seed_absent_remote_lab_file(client, RETIRED_RELATIVE, RETIRED_CONTENT)
    retired_path = client.destination / RETIRED_RELATIVE
    corrupted = b"X" * len(RETIRED_CONTENT)
    retired_path.write_bytes(corrupted)

    completed = _run(client, "sync", "--yes")
    assert completed.returncode == 0, completed.stderr + completed.stdout
    attic_path = client.destination / RETIRED_ATTIC
    assert not retired_path.exists()
    assert attic_path.read_bytes() == corrupted

    manifest = _manifest(client)
    assert RETIRED_ATTIC not in manifest["retained_files"]
    assert RETIRED_RELATIVE not in manifest["files"]
    unavailable = manifest["unavailable_files"][RETIRED_ATTIC]
    assert unavailable["reason"] == "local_sha256_mismatch"
    assert unavailable["retained"] is True
    assert unavailable["original_path"] == RETIRED_RELATIVE
    assert unavailable["observed_sha256"] == hashlib.sha256(corrupted).hexdigest()
    assert manifest["materialization"]["retained_unavailable_file_count"] == 1
    assert manifest["materialization"]["unavailable_file_count"] == 0
    assert manifest["materialization"]["complete"] is True


def test_jobs_four_downloads_every_object_with_correct_bytes(
    fake_genome_sync: FakeGenomeSync,
) -> None:
    client = fake_genome_sync
    _setup(client, "--jobs", "4")

    for relative, content in client.payloads.items():
        landed = client.destination / relative
        assert landed.read_bytes() == content, relative
    # The plan and completion objects must land too, not just the payloads.
    assert (client.destination / "labs/shortread/lab_manifest.json").exists()
    assert (client.destination / "labs/shortread/_COMPLETE.json").exists()
    manifest = _manifest(client)
    assert manifest["materialization"]["complete"] is True
    for relative in client.payloads:
        assert relative in manifest["files"]


def test_jobs_one_and_four_produce_identical_file_records(
    fake_genome_sync: FakeGenomeSync,
) -> None:
    client = fake_genome_sync
    serial_destination = client.destination.parent / "genome-serial"
    parallel_destination = client.destination.parent / "genome-parallel"

    _setup(client, "--jobs", "1", destination=str(serial_destination))
    _setup(client, "--jobs", "4", destination=str(parallel_destination))

    serial_manifest = json.loads((serial_destination / ".genome-manifest.json").read_text())
    parallel_manifest = json.loads((parallel_destination / ".genome-manifest.json").read_text())
    assert serial_manifest["files"], "expected downloaded file records"
    assert serial_manifest["files"] == parallel_manifest["files"]


def test_jobs_four_mid_run_fetch_failure_fails_closed(
    fake_genome_sync: FakeGenomeSync,
) -> None:
    client = fake_genome_sync
    # A completed snapshot, then corrupt several payloads so a re-sync must
    # re-download them concurrently under --jobs 4.
    _setup(client, "--jobs", "4")
    preexisting = b"PRE-EXISTING-LOCAL-BYTES-DO-NOT-REPLACE"
    survivor_relative = "labs/shortread/payload-4.bin"
    for relative in (
        "labs/shortread/payload-2.bin",
        survivor_relative,
        "labs/shortread/payload-6.bin",
    ):
        (client.destination / relative).write_bytes(preexisting)

    failing_environment = dict(client.environment)
    failing_environment["FAKE_B2_FAIL_DOWNLOAD_SUFFIX"] = "payload-4.bin"
    completed = subprocess.run(
        [client.command, "sync", "--yes", "--jobs", "4"],
        env=failing_environment,
        text=True,
        capture_output=True,
        check=False,
    )

    assert completed.returncode != 0
    assert "Download failed on labs/shortread/payload-4.bin" in completed.stdout, (
        completed.stdout + completed.stderr
    )
    # The failed object's pre-existing on-disk copy was never atomically replaced.
    assert (client.destination / survivor_relative).read_bytes() == preexisting


@pytest.mark.parametrize("jobs", ["1", "4"])
def test_failed_lab_update_keeps_every_installed_file(fake_genome_sync: FakeGenomeSync, jobs: str) -> None:
    client = fake_genome_sync
    _setup(client)
    before = {path: path.read_bytes() for path in client.destination.rglob("*") if path.is_file()}
    remote = Path(client.environment["FAKE_B2_ROOT"])
    changed = {name: b"new " + data for name, data in client.payloads.items()}
    _write_lab_snapshot(remote, client.donor, changed)
    arguments = [client.command, "sync", "--yes", "--jobs", jobs]
    failing = {**client.environment, "FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "payload-5.bin"}
    run = subprocess.run(arguments, check=False, env=failing, text=True, capture_output=True)
    assert run.returncode and "Download failed on labs/shortread/payload-5.bin" in run.stdout, run.stdout + run.stderr
    assert {path: path.read_bytes() for path in client.destination.rglob("*") if path.is_file()} == before
    run = subprocess.run(arguments, check=False, env=client.environment, text=True, capture_output=True)
    assert run.returncode == 0, run.stdout + run.stderr
    files = _manifest(client)["files"]
    for name, data in changed.items():
        assert (client.destination / name).read_bytes() == data and files[name]["sha256"] == hashlib.sha256(data).hexdigest()


# The start of a run touches the first two lists. The third one appears with the first changed lab file.
@pytest.mark.parametrize("name,event", [
    ("todo.tsv", "ls"), ("local-hashes.tsv", "ls"), ("replacements.tsv", "payload-3.bin"), ("local-hashes.tsv", "payload-3.bin"),
])
def test_a_list_that_cannot_be_written_stops_the_sync(fake_genome_sync: FakeGenomeSync, tmp_path: Path, name: str, event: str) -> None:
    client = fake_genome_sync
    _setup(client)
    before = {path: path.read_bytes() for path in client.destination.rglob("*") if path.is_file()}
    changed = {name: b"new " + data for name, data in client.payloads.items()}
    _write_lab_snapshot(Path(client.environment["FAKE_B2_ROOT"]), client.donor, changed)
    real, tmp = Path(client.environment["PATH"].split(":")[0]) / "uvx", tmp_path / "tmp"
    tmp.mkdir()
    # A path that needs quotes proves that the wrapper still reaches the real fake.
    moved = tmp_path / 'a$case"q' / "uvx-real"
    moved.parent.mkdir()
    real.rename(moved)
    real.write_text(f'#!/bin/bash\ncase "$*" in *"{event}"*) for d in "$TMPDIR"/genome-download.*; do touch "$d/{name}"; chmod 400 "$d/{name}"; done ;; esac\n'
                    f'exec {shlex.quote(str(moved))} "$@"\n')
    real.chmod(0o755)
    run = subprocess.run(
        [client.command, "sync", "--yes", "--jobs", "1"],
        check=False,
        env={**client.environment, "TMPDIR": str(tmp)},
        text=True,
        capture_output=True,
    )
    assert run.returncode and "Sync complete" not in run.stdout and "Check the free disk space" in run.stdout, run.stdout
    assert {path: path.read_bytes() for path in client.destination.rglob("*") if path.is_file()} == before


def test_no_write_of_the_shell_goes_unchecked() -> None:
    """A redirect or copy that fails must stop the run. Only the log and the worker bookkeeping may fail."""
    import genome_sync

    lines = (Path(genome_sync.__file__).with_name("download-genome.sh")).read_text().splitlines()
    writes = [line.strip() for line in lines if re.search(r'>>? ?"\$|^\s*(cp|mv|mkdir|touch|mkfifo|rm) ', line)]
    allowed = ('"$SESSION_LOG"', "prefetch_", "PREFETCH_", 'rm -rf -- "$TEMP_ROOT"', '"$download_log"')
    unchecked = [line for line in writes if not re.search(r"\|\|| && return 0$|\\$", line) and not any(name in line for name in allowed)]
    assert len(writes) > 15 and unchecked == []


def test_missing_lab_files_name_the_command_that_restores_them(fake_genome_sync: FakeGenomeSync, publish) -> None:
    client = fake_genome_sync
    publish(client)
    _run(client, "setup", "--dest", str(client.destination), "--yes", "--exclude", "results", client.donor)
    assert _run(client, "sync", "--yes", "--only", "results").returncode == 0
    gone, bad = (client.destination / name for name in sorted(client.payloads)[:2])
    gone.unlink()
    bad.write_bytes(b"damaged")
    run = _run(client, "sync", "--yes", "--only", "results")
    assert run.returncode == 0 and "Missing or damaged lab files: 2. Run genome-sync sync --only lab." in run.stdout
    run = _run(client, "local", "verify", str(client.destination), ASSAY)
    assert run.returncode == 0 and "Only the results were checked. genome-sync sync --only lab checks" in run.stderr
    run = _run(client, "sync", "--yes", "--only", "lab")
    assert run.returncode == 0 and "Missing or damaged" not in run.stdout, run.stdout
    assert all((client.destination / name).read_bytes() == data for name, data in client.payloads.items())


@pytest.mark.parametrize("schema", [6, 7])
def test_older_folder_names_the_way_out(fake_genome_sync: FakeGenomeSync, schema: int) -> None:
    client = fake_genome_sync
    client.destination.mkdir()
    old = client.destination / ".genome-manifest.json"
    old.write_text(json.dumps({"schema": schema, "donor": client.donor, "files": {}}))
    run = _run(client, "setup", "--dest", str(client.destination), "--only", "lab", "--yes", client.donor)
    assert run.returncode and (f"An older genome-sync made this folder. Keep this folder and run genome-sync setup --dest NEW {client.donor}, "
                               "where NEW is an empty folder.") in run.stdout + run.stderr
    assert [path for path in client.destination.rglob("*") if path.is_file()] == [old]
    new = dataclasses.replace(client, destination=client.destination.with_name("new"))
    _setup(new)


def test_lab_files_return_when_the_new_state_is_not_published(fake_genome_sync: FakeGenomeSync, tmp_path: Path) -> None:
    from genome_sync.storage import Refused
    from genome_sync.transaction import replacing

    client = fake_genome_sync
    _setup(client)
    root, prior = client.destination, _manifest(client)
    names = sorted(client.payloads)[:3]
    work = root / ".genome-download-tmp.test"
    work.mkdir()
    for name in names:
        (work / Path(name).name).write_bytes(b"new")
    (work / "replacements.tsv").write_text("".join(f"{name}\t{work / Path(name).name}\n" for name in names))
    with pytest.raises(Refused, match="not published"), replacing(root, work, prior):
        assert all((root / name).read_bytes() == b"new" for name in names)
        raise Refused("not published")
    assert all((root / name).read_bytes() == client.payloads[name] for name in names)


def test_first_lab_sync_replaces_no_foreign_file(fake_genome_sync: FakeGenomeSync) -> None:
    client = fake_genome_sync
    same, other = sorted(client.payloads)[:2]
    for name, data in ((same, client.payloads[same]), (other, b"mine")):
        (client.destination / name).parent.mkdir(parents=True, exist_ok=True)
        (client.destination / name).write_bytes(data)
    run = _run(client, "setup", "--dest", str(client.destination), "--only", "lab", "--yes", client.donor)
    assert run.returncode and f"{other} is already in this folder with other contents" in run.stdout
    assert (client.destination / other).read_bytes() == b"mine" and not (client.destination / ".genome-manifest.json").exists()
    assert sorted(path.name for path in (client.destination / other).parent.iterdir()) == sorted(Path(name).name for name in (same, other))
    (client.destination / other).unlink()
    _setup(client)


@pytest.mark.parametrize("bad_jobs", ["0", "99", "abc"])
def test_jobs_rejects_out_of_range_or_non_numeric(
    fake_genome_sync: FakeGenomeSync,
    bad_jobs: str,
) -> None:
    client = fake_genome_sync
    completed = _run(client, "sync", "--jobs", bad_jobs, "--yes")
    assert completed.returncode != 0
    assert "--jobs must be" in completed.stderr, completed.stderr + completed.stdout


# --- donor-root-export-manifest/v5: zstd transport, plain files on disk ---------

ASSAY = "shortread"
ROOT_V4 = "donor-root-export-manifest/v4"
ROOT_V5 = "donor-root-export-manifest/v5"
RESULTS_ASSETS = {
    "AGENTS.md": b"# Agent guide\n",
    "CLAUDE.md": b"# Agent guide\n",
    "README.md": b"# Results\n",
}
BIG_TSV = b"".join(
    f"chr1\t{position}\tA\tG\t0.{position % 97:02d}\n".encode() for position in range(20000)
)
TABLE_JSON = json.dumps([{"gene": f"G{index}", "score": index / 7} for index in range(3000)]).encode()
SUMMARY_JSON = b'{"rows": 20000}\n'
# A stage output that is itself gzip bytes ships plain and must stay compressed.
CALLS_VCF_GZ = gzip.compress(b"##fileformat=VCFv4.2\n#CHROM\tPOS\n", mtime=0)
DROP = object()


def _sha256(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def _plain_text(text: str) -> str:
    return re.sub(r"\x1b\[[0-9;]*m", "", text)


def _plain(path: str, content: bytes) -> tuple[dict[str, Any], bytes]:
    return {"path": path, "bytes": len(content), "sha256": _sha256(content)}, content


def _encoded(
    logical: str,
    content: bytes,
    *,
    stored: bytes | None = None,
    **overrides: object,
) -> tuple[dict[str, Any], bytes]:
    """One v5 encoded object: bytes/sha256 describe the STORED zstd object (built
    from `stored` when given, e.g. a damaged stream), logical_* the plain file.
    `overrides` replace entry fields to build contract violations."""
    stored_bytes = zstd.compress(content, level=1) if stored is None else stored
    entry: dict[str, Any] = {
        "path": logical + ".zst",
        "bytes": len(stored_bytes),
        "sha256": _sha256(stored_bytes),
        "encoding": "zstd",
        "logical_path": logical,
        "logical_bytes": len(content),
        "logical_sha256": _sha256(content),
    }
    entry.update(overrides)
    return entry, stored_bytes


def _v5_objects(*, big: tuple[dict[str, Any], bytes] | None = None) -> list:
    return [
        _encoded("stage_a/big.tsv", BIG_TSV) if big is None else big,
        _plain("stage_a/calls.vcf.gz", CALLS_VCF_GZ),
        _plain("stage_a/summary.json", SUMMARY_JSON),
        _encoded("stage_b/table.json", TABLE_JSON),
    ]


def _write_results_snapshot(
    client: FakeGenomeSync,
    objects: list,
    *,
    schema: str = ROOT_V5,
    include_guides: bool = True,
    assay: str = ASSAY,
    published_at: str = "2026-10-01T00:00:00Z",
    root_overrides: dict[str, object] | None = None,
) -> None:
    """Replace the fake remote results prefix with one activated snapshot: root
    manifest, completion marker binding its stored object set, and the objects."""
    guides = RESULTS_ASSETS if include_guides else {}
    entries = sorted(
        [*objects, *(_plain(name, content) for name, content in guides.items())],
        key=lambda item: str(item[0]["path"]),
    )
    root: dict[str, object] = {
        "schema_version": schema,
        "sample_id": "sample-001",
        "donor_id": client.donor,
        "assay_id": assay,
        "objects": [entry for entry, _content in entries],
        "object_count": len(entries),
        "object_bytes": sum(int(entry["bytes"]) for entry, _content in entries),
        "transport_codec": {"codec": "zstd", "level": 1},
    }
    for key, value in (root_overrides or {}).items():
        if value is DROP:
            root.pop(key)
        else:
            root[key] = value
    manifest_bytes = (json.dumps(root, indent=2, sort_keys=True) + "\n").encode()
    object_set = sorted(
        [
            {"path": entry["path"], "bytes": entry["bytes"], "sha256": entry["sha256"]}
            for entry, _content in entries
        ]
        + [{"path": "manifest.json", "bytes": len(manifest_bytes), "sha256": _sha256(manifest_bytes)}],
        key=lambda item: str(item["path"]),
    )
    marker = {
        "schema_version": "donor-results-completion/v5",
        "sample_id": "sample-001",
        "donor_id": client.donor,
        "assay_id": assay,
        "plan_sha256": _sha256(manifest_bytes),
        "destination": {
            "sink": "b2",
            "bucket": "computational-genomics",
            "prefix": f"{client.donor}/results/{assay}",
            "representation": "flat",
        },
        "object_set_sha256": _sha256(
            json.dumps(object_set, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
        ),
        "object_count": len(object_set),
        "object_bytes": sum(int(item["bytes"]) for item in object_set),
        "published_at": published_at,
    }
    files = {str(entry["path"]): content for entry, content in entries}
    files["manifest.json"] = manifest_bytes
    files["_COMPLETE.json"] = (json.dumps(marker, sort_keys=True) + "\n").encode()
    donor_root = Path(client.environment["FAKE_B2_ROOT"]) / client.donor
    results_root = donor_root / "results" / assay
    currency = results_root / "_currency.json"
    if currency.is_file():
        files[currency.name] = currency.read_bytes()
    shutil.rmtree(results_root, ignore_errors=True)
    for relative, content in files.items():
        target = (donor_root if relative.startswith("sources/") else results_root) / relative
        if relative.startswith("sources/") and target.exists():
            if target.read_bytes() != content:
                raise ValueError("fixture attempted to overwrite a shared source")
            continue
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content)


def _sync_results(
    client: FakeGenomeSync,
    *arguments: str,
    environment: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    env = client.environment if environment is None else environment
    return subprocess.run(
        [
            client.command,
            "--dest",
            str(client.destination),
            "--only",
            "results",
            "--yes",
            *arguments,
            client.donor,
        ],
        env={**SETUP_KEYS, **env},
        text=True,
        capture_output=True,
        check=False,
    )


def _no_transport_downloads(client: FakeGenomeSync) -> dict[str, str]:
    """Environment under which fetching any .zst object fails the sync."""
    return {**client.environment, "FAKE_B2_FAIL_DOWNLOAD_SUFFIX": ".zst"}


def _results_dir(client: FakeGenomeSync) -> Path:
    return client.destination / _manifest(client)["active_results"][ASSAY]["local_path"]


def _write_results_withdrawal(
    client: FakeGenomeSync,
    *,
    status: str = "withdrawn",
    replacement_plan_sha256: str = "",
    **overrides: object,
) -> dict[str, Any]:
    remote = Path(client.environment["FAKE_B2_ROOT"]) / client.donor / "results" / ASSAY
    marker = json.loads((remote / "_COMPLETE.json").read_text())
    withdrawal = {
        "schema_version": "donor-results-withdrawal/v1",
        "sample_id": marker["sample_id"],
        "donor_id": marker["donor_id"],
        "assay_id": marker["assay_id"],
        "plan_sha256": marker["plan_sha256"],
        "status": status,
        "reason": "The interpretation needs correction; do not rely on this package.",
        "withdrawn_at": "2026-10-15T00:00:00Z",
        "replacement_plan_sha256": replacement_plan_sha256,
    }
    withdrawal.update(overrides)
    (remote / "_WITHDRAWN.json").write_text(json.dumps(withdrawal, sort_keys=True) + "\n")
    return withdrawal


def test_fixture_repr_excludes_environment_without_changing_subprocess_values() -> None:
    client = FakeGenomeSync(
        command=Path("/synthetic/client"),
        destination=Path("/synthetic/destination"),
        environment={"TEST_ONLY_SECRET": "fixture-sensitive-sentinel"},
        config_file=Path("/synthetic/config"),
        donor="synthetic",
        payloads={},
    )
    assert "fixture-sensitive-sentinel" not in repr(client)
    assert client.environment["TEST_ONLY_SECRET"] == "fixture-sensitive-sentinel"


@pytest.mark.parametrize("status", ["withdrawn", "superseded"])
def test_withdrawn_results_refuse_with_reason_and_retain_local_notice(
    fake_genome_sync: FakeGenomeSync,
    publish,
    status: str,
) -> None:
    client = fake_genome_sync
    publish(client)
    assert _sync_results(client).returncode == 0
    prior_manifest = (client.destination / ".genome-manifest.json").read_bytes()
    withdrawal = _write_results_withdrawal(
        client,
        status=status,
        replacement_plan_sha256="9" * 64 if status == "superseded" else "",
    )

    completed = _sync_results(client)

    assert completed.returncode != 0
    assert status in completed.stderr
    assert str(withdrawal["reason"]) in completed.stderr
    assert (client.destination / ".genome-manifest.json").read_bytes() == prior_manifest
    assert (_results_dir(client) / "stage_a/result.tsv").read_bytes() == b"1"
    notices = json.loads((client.destination / ".genome-withdrawals.json").read_text())
    assert withdrawal in notices["withdrawals"].values()
    assert (client.destination / ".genome-withdrawals.json").stat().st_mode & 0o077 == 0
    from genome_sync.reader import Reader
    from genome_sync.storage import SnapshotStaleWithdrawn

    with pytest.raises(SnapshotStaleWithdrawn):
        Reader(client.destination, ASSAY)


def test_withdrawal_without_completion_is_recorded_and_reported(
    fake_genome_sync: FakeGenomeSync,
    publish,
) -> None:
    client = fake_genome_sync
    publish(client)
    withdrawal = _write_results_withdrawal(client)
    remote = Path(client.environment["FAKE_B2_ROOT"]) / client.donor / "results" / ASSAY
    (remote / "_COMPLETE.json").unlink()
    (remote / "manifest.json").unlink()

    completed = _sync_results(client)

    assert completed.returncode != 0
    assert str(withdrawal["reason"]) in completed.stderr
    notices = json.loads((client.destination / ".genome-withdrawals.json").read_text())
    assert withdrawal in notices["withdrawals"].values()
    assert not (client.destination / ".genome-manifest.json").exists()


def test_recorded_withdrawal_blocks_old_descriptor_after_remote_notice_disappears(
    fake_genome_sync: FakeGenomeSync,
    publish,
) -> None:
    client = fake_genome_sync
    publish(client)
    withdrawal = _write_results_withdrawal(client)
    assert _sync_results(client).returncode != 0
    remote = Path(client.environment["FAKE_B2_ROOT"]) / client.donor / "results" / ASSAY
    (remote / "_WITHDRAWN.json").unlink()

    completed = _sync_results(client)

    assert completed.returncode != 0
    assert str(withdrawal["reason"]) in completed.stderr
    assert not (client.destination / ".genome-manifest.json").exists()


def test_existing_withdrawal_history_vetoes_first_native_activation(fake_genome_sync, publish):
    from genome_sync.storage import BASE, HISTORY, SELECTOR

    client = fake_genome_sync
    publish(client)
    notice = _write_results_withdrawal(client, reason="Retrait confirmé.")
    remote = Path(client.environment["FAKE_B2_ROOT"]) / client.donor / "results" / ASSAY
    (remote / "_WITHDRAWN.json").unlink()
    digest = _sha256(json.dumps(
        notice, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode())
    history = {
        "schema_version": "genome-sync-results-withdrawals/v1",
        "donor_id": client.donor,
        "withdrawals": {digest: notice},
    }
    root = client.destination
    root.mkdir()
    (root / HISTORY).write_text(json.dumps(history))
    for args in [("--dry-run",), ()]:
        failed = _sync_results(client, *args)
        assert failed.returncode != 0 and notice["reason"] in failed.stderr
        assert not (root / SELECTOR).exists()
        assert (root / BASE).exists() == (not args)
        assert json.loads((root / HISTORY).read_text()) == history
    publish(client, 2)
    accepted = _sync_results(client)
    assert accepted.returncode == 0, accepted.stderr
    assert json.loads((root / HISTORY).read_text()) == history
    assert _manifest(client)["active_results"][ASSAY]["identity"]["generation"] == 2


@pytest.mark.parametrize("schema", [7, 8])
def test_existing_non_native_result_cannot_seed_or_survive_a_sync(
    fake_genome_sync, publish, schema,
):
    from genome_sync.storage import SELECTOR

    client = fake_genome_sync
    publish(client)
    assert _sync_results(client).returncode == 0
    old = _manifest(client)
    old["schema"] = schema
    prefix = old["active_results"][ASSAY]["local_path"]
    files = old["files"]
    files[f"{prefix}/v5/manifest.json"] = files.pop(f"{prefix}/v6/manifest.json")
    path = client.destination / SELECTOR
    path.write_text(json.dumps(old))
    publish(client, 2)
    for section in ("lab", "results"):
        failed = _run(client, "--dest", str(client.destination), "--only", section, "--yes", client.donor)
        assert failed.returncode != 0
        assert "invalid descriptor schema" in failed.stderr or "requires native v6" in failed.stderr
        assert _manifest(client) == old
        assert (_results_dir(client) / "stage_a/result.tsv").read_bytes() == b"1"


def test_new_plan_can_install_while_prior_withdrawal_is_preserved(
    fake_genome_sync: FakeGenomeSync,
    publish,
) -> None:
    client = fake_genome_sync
    publish(client)
    withdrawal = _write_results_withdrawal(client)
    assert _sync_results(client).returncode != 0
    publish(client, 2)
    remote = Path(client.environment["FAKE_B2_ROOT"]) / client.donor / "results" / ASSAY
    (remote / "_WITHDRAWN.json").write_text(json.dumps(withdrawal) + "\n")

    completed = _sync_results(client, "--prune")

    assert completed.returncode == 0, completed.stderr + completed.stdout
    assert (_results_dir(client) / "stage_a/result.tsv").read_bytes() == b"2"
    notices = json.loads((client.destination / ".genome-withdrawals.json").read_text())
    assert withdrawal in notices["withdrawals"].values()


def test_withdrawal_dry_run_reports_reason_without_retaining_notice(
    fake_genome_sync: FakeGenomeSync,
    publish,
) -> None:
    client = fake_genome_sync
    publish(client)
    withdrawal = _write_results_withdrawal(client)

    completed = _sync_results(client, "--dry-run")

    assert completed.returncode != 0
    assert str(withdrawal["reason"]) in completed.stderr
    assert not (client.destination / ".genome-withdrawals.json").exists()
    assert not (client.destination / ".genome-manifest.json").exists()


def test_withdrawal_during_download_refuses_local_activation(
    fake_genome_sync: FakeGenomeSync,
    publish,
    tmp_path: Path,
) -> None:
    client = fake_genome_sync
    publish(client)
    withdrawal = _write_results_withdrawal(client)
    remote = Path(client.environment["FAKE_B2_ROOT"]) / client.donor / "results" / ASSAY
    (remote / "_WITHDRAWN.json").unlink()
    late_notice = tmp_path / "withdraw-after-download.json"
    late_notice.write_text(json.dumps(withdrawal))

    completed = _sync_results(
        client,
        environment={**client.environment, "FAKE_B2_WITHDRAWAL_ON_RESULT_DOWNLOAD": str(late_notice)},
    )

    assert completed.returncode != 0
    assert "changed during download" in completed.stderr
    assert not (client.destination / ".genome-manifest.json").exists()
    notices = json.loads((client.destination / ".genome-withdrawals.json").read_text())
    assert withdrawal in notices["withdrawals"].values()


@pytest.mark.parametrize("prune", [False, True])
def test_failed_replacement_preserves_prior_immutable_descriptor(
    fake_genome_sync: FakeGenomeSync,
    publish,
    tmp_path: Path,
    prune: bool,
) -> None:
    client = fake_genome_sync
    old_payload = b"1"
    publish(client, extra=[_plain("stage_a/old-only.tsv", b"old only")])
    assert _sync_results(client).returncode == 0
    previous = _manifest(client)
    previous_path = _results_dir(client)
    publish(client, 2)
    withdrawal = _write_results_withdrawal(client)
    remote = Path(client.environment["FAKE_B2_ROOT"]) / client.donor / "results" / ASSAY
    (remote / "_WITHDRAWN.json").unlink()
    late_notice = tmp_path / "withdraw-replacement.json"
    late_notice.write_text(json.dumps(withdrawal))

    failed = _sync_results(
        client,
        *(('--prune',) if prune else ()),
        environment={**client.environment, "FAKE_B2_WITHDRAWAL_ON_RESULT_DOWNLOAD": str(late_notice)},
    )

    assert failed.returncode != 0
    assert "changed during download" in failed.stderr
    assert _manifest(client) == previous
    assert _results_dir(client) == previous_path
    assert (previous_path / "stage_a/result.tsv").read_bytes() == old_payload
    assert (previous_path / "stage_a/old-only.tsv").read_bytes() == b"old only"
    notices = json.loads((client.destination / ".genome-withdrawals.json").read_text())
    assert withdrawal in notices["withdrawals"].values()

    lab = _run(client, "--dest", str(client.destination), "--only", "lab", "--yes", client.donor)
    assert lab.returncode == 0, lab.stderr + lab.stdout
    assert _manifest(client)["active_results"] == previous["active_results"]
    publish(client, 3)
    corrected = _sync_results(client)
    assert corrected.returncode == 0, corrected.stderr + corrected.stdout
    complete = _manifest(client)
    assert (_results_dir(client) / "stage_a/result.tsv").read_bytes() == b"3"
    assert complete["materialization"]["complete"] is True
    assert complete["active_results"][ASSAY]["local_materialization_complete"] is True
    assert complete["active_results"][ASSAY]["remote_activation_validated"] is True


@pytest.mark.parametrize("malformed", ["materialization", "active_result"])
def test_malformed_prior_validation_state_refuses_before_results_replacement(
    fake_genome_sync: FakeGenomeSync,
    publish,
    malformed: str,
) -> None:
    client = fake_genome_sync
    old_payload = b"1"
    publish(client)
    assert _sync_results(client).returncode == 0
    manifest_path = client.destination / ".genome-manifest.json"
    previous = _manifest(client)
    if malformed == "materialization":
        previous["materialization"]["complete"] = "true"
    else:
        previous["active_results"][ASSAY]["remote_activation_validated"] = "true"
    manifest_path.write_text(json.dumps(previous) + "\n")
    malformed_bytes = manifest_path.read_bytes()
    publish(client, 2)

    failed = _sync_results(client)

    assert failed.returncode != 0
    error = "malformed materialization" if malformed == "materialization" else "incomplete materialization"
    assert error in failed.stdout + failed.stderr
    assert manifest_path.read_bytes() == malformed_bytes
    assert (_results_dir(client) / "stage_a/result.tsv").read_bytes() == old_payload
    _assert_no_temp_left(client)


def test_lab_only_cannot_revalidate_intact_interrupted_results(
    fake_genome_sync: FakeGenomeSync,
    publish,
) -> None:
    client = fake_genome_sync
    publish(client)
    assert _sync_results(client).returncode == 0
    manifest = _manifest(client)
    manifest["materialization"]["complete"] = False
    manifest["active_results"][ASSAY]["remote_activation_validated"] = False
    manifest["active_results"][ASSAY]["local_materialization_complete"] = False
    (client.destination / ".genome-manifest.json").write_text(json.dumps(manifest) + "\n")

    lab = _run(client, "--dest", str(client.destination), "--only", "lab", "--yes", client.donor)

    assert lab.returncode != 0 and "incomplete materialization" in lab.stderr
    carried = _manifest(client)
    assert carried == manifest
    assert carried["materialization"]["omitted_file_count"] == 0
    assert carried["materialization"]["unavailable_file_count"] == 0
    assert carried["materialization"]["complete"] is False
    assert carried["active_results"][ASSAY]["remote_activation_validated"] is False
    assert carried["active_results"][ASSAY]["local_materialization_complete"] is False


@pytest.mark.parametrize("selection", ["lab", "exclude_results", "dry_run", "cancel"])
def test_results_validation_survives_without_an_accepted_results_update(
    fake_genome_sync: FakeGenomeSync,
    publish,
    selection: str,
) -> None:
    client = fake_genome_sync
    old_payload = b"1"
    publish(client)
    assert _sync_results(client).returncode == 0
    manifest_path = client.destination / ".genome-manifest.json"
    prior_bytes = manifest_path.read_bytes()
    prior_active = _manifest(client)["active_results"][ASSAY]
    publish(client, 2)
    if selection == "cancel":
        cancelled = pexpect.spawn(
            str(client.command),
            ["--dest", str(client.destination), "--only", "results", client.donor],
            env={**client.environment, **SETUP_KEYS},
            encoding="utf-8",
            timeout=15,
        )
        cancelled.expect(r"Apply this verified update\?.*\[Y/n\]")
        cancelled.sendline("n")
        cancelled.expect("Report closed. Run genome-sync sync --only results.")
        cancelled.expect(pexpect.EOF)
        cancelled.close()
        assert cancelled.exitstatus == 0 and cancelled.before is not None and "Sync complete." not in cancelled.before
    else:
        arguments = {
            "lab": ("--only", "lab"),
            "exclude_results": ("--exclude", "results"),
            "dry_run": ("--only", "results", "--dry-run"),
        }[selection]
        completed = _run(
            client, "--dest", str(client.destination), *arguments, "--yes", client.donor
        )
        assert completed.returncode == 0, completed.stderr + completed.stdout

    assert (_results_dir(client) / "stage_a/result.tsv").read_bytes() == old_payload
    assert _manifest(client)["active_results"][ASSAY] == prior_active
    assert _manifest(client)["materialization"]["complete"] is True
    if selection in {"dry_run", "cancel"}:
        assert manifest_path.read_bytes() == prior_bytes


@pytest.mark.parametrize(
    "changes",
    [
        {"donor_id": "OTHER"},
        {"assay_id": "other"},
        {"sample_id": "other-sample"},
        {"plan_sha256": "bad"},
        {"status": ["withdrawn"]},
        {"reason": " "},
        {"reason": "unsafe\nmessage"},
        {"withdrawn_at": "2026-10-15T00:00:00"},
        {"status": "superseded", "replacement_plan_sha256": ""},
    ],
)
def test_invalid_withdrawal_only_preserves_a_scoped_plan_denial(
    fake_genome_sync: FakeGenomeSync,
    publish,
    changes: dict,
) -> None:
    client = fake_genome_sync
    publish(client)
    _write_results_withdrawal(client, **changes)

    completed = _sync_results(client)

    assert completed.returncode != 0
    assert "withdrawal" in completed.stderr
    assert "Traceback" not in completed.stderr
    notices = json.loads((client.destination / ".genome-withdrawals.json").read_text())
    scoped = not changes.keys() & {"donor_id", "assay_id", "plan_sha256"}
    assert bool(notices["withdrawals"]) == scoped
    assert not (client.destination / ".genome-manifest.json").exists()


def test_lab_only_still_syncs_when_results_are_withdrawn(
    fake_genome_sync: FakeGenomeSync,
    publish,
) -> None:
    client = fake_genome_sync
    publish(client)
    _write_results_withdrawal(client)

    completed = _run(client, "--dest", str(client.destination), "--only", "lab", "--yes", client.donor)

    assert completed.returncode == 0, completed.stderr + completed.stdout
    assert (client.destination / "labs/shortread/payload-1.bin").exists()
    assert not json.loads((client.destination / ".genome-withdrawals.json").read_text())["withdrawals"]


def _assert_no_temp_left(client: FakeGenomeSync) -> None:
    assert not list(client.destination.glob(".genome-download-tmp.*"))


def test_shared_sources_follow_the_union_of_active_results(fake_genome_sync, tmp_path):
    from test_native_activation import make_delivery, package, sync
    from test_reader_evidence import report, sources

    client = fake_genome_sync
    root = client.destination
    donor = Path(client.environment["FAKE_B2_ROOT"]) / client.donor
    log = tmp_path / "downloads.log"
    client = dataclasses.replace(client, environment={**client.environment, "FAKE_B2_DOWNLOAD_LOG": str(log)})
    files = report(tmp_path)
    companion = sources(files)
    rep2_dir = tmp_path / "rep2"
    rep2_dir.mkdir()
    files_second = report(rep2_dir, assays=("second",))
    companion_second = sources(files_second)
    companions = {ASSAY: companion, "second": companion_second}
    shared = {k: v for k, v in companion.items() if k.startswith("sources/")}
    assert len(shared) == 2

    def stored(path, value):
        return _plain(path, value) if path.endswith(".pdf") else _encoded(path, value)

    extras = files + [stored(k, v) for k, v in companion.items()]
    extras_second = files_second + [stored(k, v) for k, v in companion_second.items()]
    first, second = make_delivery(tmp_path / "first"), make_delivery(tmp_path / "second", "second")
    package(client, first, 1, extra=extras)
    package(client, second, 1, assay="second", extra=extras_second)
    sync(client)
    inventory = _manifest(client)
    for path, value in shared.items():
        wire = stored(path, value)[0]["path"]
        assert log.read_text().splitlines().count(f"{client.donor}/{wire}") == 1
        assert (root / path).read_bytes() == value
        assert inventory["files"][path]["sha256"] == _sha256(value)
    for name, record in inventory["active_results"].items():
        assert record["local_path"] == f"results/{name}/{record['install_id']}"
        release = root / record["local_path"]
        assert (release / "sources.tsv").read_bytes() == companions[name]["sources.tsv"]
        assert not (release / "sources").exists() and not (release / "_currency.json").exists()

    log.write_text("")
    package(client, first, 2)
    sync(client, "--prune")
    assert all((root / path).read_bytes() == data for path, data in shared.items())
    package(client, second, 2, assay="second")
    sync(client)
    assert _manifest(client)["active_results"]["second"]["identity"]["generation"] == 2
    for path, data in shared.items():
        # The store keeps what no active release lists. The client neither fetches it nor stops.
        assert (donor / stored(path, data)[0]["path"]).is_file()
        assert not (root / path).exists() and (root / "_retained" / path).read_bytes() == data
    lab = _run(client, "--dest", str(root), "--yes", "--only", "lab", "--prune", client.donor)
    assert lab.returncode == 0, lab.stderr + lab.stdout
    package(client, first, 3, extra=extras)
    sync(client)
    assert "/sources/" not in log.read_text()
    for path, data in shared.items():
        assert (root / path).read_bytes() == data and not (root / "_retained" / path).exists()
        assert f"_retained/{path}" not in _manifest(client)["retained_files"]


def test_shared_sources_reject_conflicting_pins_before_transfer(fake_genome_sync, tmp_path):
    from test_native_activation import make_delivery, package, sync

    client = fake_genome_sync
    path = f"sources/papers/{_sha256(b'paper')}.pdf"
    package(client, make_delivery(tmp_path / "first"), 1, extra=[_encoded(path, b"paper")])
    second = make_delivery(tmp_path / "second", "second")
    package(client, second, 1, assay="second", extra=[_encoded(path, b"paper", logical_bytes=1)])
    sync(client, fail="conflicting shared source pins")
    assert not (client.destination / path).exists()
    assert not (client.destination / ".genome-manifest.json").exists()


@pytest.mark.parametrize("jobs", ["1", "4"])
def test_v5_package_installs_plain_files_at_logical_paths(
    fake_genome_sync: FakeGenomeSync,
    publish,
    jobs: str,
) -> None:
    client = fake_genome_sync
    publish(client, extra=_v5_objects())

    completed = _sync_results(client, "--jobs", jobs)
    assert completed.returncode == 0, completed.stderr + completed.stdout
    results = _results_dir(client)
    for logical_path, content in (("stage_a/big.tsv", BIG_TSV), ("stage_b/table.json", TABLE_JSON)):
        assert (results / logical_path).read_bytes() == content
        assert not (results / f"{logical_path}.zst").exists()
    # A plain object that happens to be gzip bytes is installed exactly as shipped.
    assert (results / "stage_a/calls.vcf.gz").read_bytes() == CALLS_VCF_GZ
    _assert_no_temp_left(client)

    manifest = _manifest(client)
    assert manifest["schema"] == 8
    assert manifest["materialization"]["complete"] is True
    stored = zstd.compress(BIG_TSV, level=1)
    prefix = manifest["active_results"][ASSAY]["local_path"]
    assert manifest["files"][f"{prefix}/stage_a/big.tsv"] == {
        "size": len(BIG_TSV),
        "sha256": _sha256(BIG_TSV),
        "remote_sha1": None,
        "proof": "activated_plan_zstd_decoded_sha256_verified",
        "transport": {
            "encoding": "zstd",
            "path": f"results/{ASSAY}/stage_a/big.tsv.zst",
            "bytes": len(stored),
            "sha256": _sha256(stored),
            "remote_sha1": hashlib.sha1(stored, usedforsecurity=False).hexdigest(),
        },
    }
    assert not any(path.endswith(("big.tsv.zst", "table.json.zst")) for path in manifest["files"])
    plain_record = manifest["files"][f"{prefix}/stage_a/calls.vcf.gz"]
    assert "transport" not in plain_record
    assert plain_record["sha256"] == _sha256(CALLS_VCF_GZ)
    assert plain_record["proof"] == "activated_plan_sha256_verified"
    log = (Path(client.environment["XDG_STATE_HOME"]) / "genome-sync" / "sync.log").read_text()
    assert f"file decode encoding=zstd stored_bytes={len(stored)} logical_bytes={len(BIG_TSV)}" in log
    assert "proof=activated_plan_zstd_decoded_sha256_verified" in log


def test_v5_second_sync_and_relocation_reuse_without_downloading(
    fake_genome_sync: FakeGenomeSync,
    publish,
) -> None:
    client = fake_genome_sync
    publish(client, extra=_v5_objects())
    first = _sync_results(client)
    assert first.returncode == 0, first.stderr + first.stdout

    repeated = _sync_results(client, environment=_no_transport_downloads(client))
    assert repeated.returncode == 0, repeated.stderr + repeated.stdout
    assert "0 new · 0 updated" in _plain_text(repeated.stdout)
    prefix = _manifest(client)["active_results"][ASSAY]["local_path"]
    record = _manifest(client)["files"][f"{prefix}/stage_a/big.tsv"]
    assert record["proof"] == "activated_plan_logical_sha256_verified"
    assert record["sha256"] == _sha256(BIG_TSV)
    assert record["transport"]["path"] == f"results/{ASSAY}/stage_a/big.tsv.zst"

    # A snapshot that moves the file is served from the local decoded bytes.
    relocated = [_encoded("stage_c/big.tsv", BIG_TSV), *_v5_objects()[1:]]
    publish(client, 2, extra=relocated)
    moved = _sync_results(client, environment=_no_transport_downloads(client))
    assert moved.returncode == 0, moved.stderr + moved.stdout
    assert "reused locally" in _plain_text(moved.stdout)
    results = _results_dir(client)
    assert (results / "stage_c/big.tsv").read_bytes() == BIG_TSV
    assert not (results / "stage_c/big.tsv.zst").exists()
    manifest = _manifest(client)
    moved_prefix = manifest["active_results"][ASSAY]["local_path"]
    assert moved_prefix != prefix
    moved_record = manifest["files"][f"{moved_prefix}/stage_c/big.tsv"]
    assert moved_record["proof"] == "activated_plan_logical_sha256_verified"
    assert moved_record["transport"]["path"] == f"results/{ASSAY}/stage_c/big.tsv.zst"
    retired = manifest["retained_files"][f"_retained/{prefix}/stage_a/big.tsv"]
    assert retired["transport"]["path"] == f"results/{ASSAY}/stage_a/big.tsv.zst"


def test_v5_dropped_encoded_file_is_retired_to_attic_and_restored(
    fake_genome_sync: FakeGenomeSync,
    publish,
) -> None:
    client = fake_genome_sync
    publish(client, extra=_v5_objects())
    assert _sync_results(client).returncode == 0

    prefix = _manifest(client)["active_results"][ASSAY]["local_path"]
    dropped = [item for item in _v5_objects() if item[0]["path"] != "stage_a/big.tsv.zst"]
    publish(client, 2, extra=dropped)
    retired = _sync_results(client)
    assert retired.returncode == 0, retired.stderr + retired.stdout
    assert "to retire to _retained/" in _plain_text(retired.stdout)
    live = _results_dir(client) / "stage_a/big.tsv"
    attic = client.destination / "_retained" / prefix / "stage_a/big.tsv"
    assert not live.exists()
    assert attic.read_bytes() == BIG_TSV
    assert not list(client.destination.rglob("big.tsv.zst"))

    manifest = _manifest(client)
    record = manifest["retained_files"][f"_retained/{prefix}/stage_a/big.tsv"]
    assert record["original_path"] == f"{prefix}/stage_a/big.tsv"
    assert record["reason"] == "absent_from_active_snapshot"
    assert record["size"] == len(BIG_TSV)
    assert record["sha256"] == _sha256(BIG_TSV)
    assert record["transport"]["path"] == f"results/{ASSAY}/stage_a/big.tsv.zst"
    assert f"{prefix}/stage_a/big.tsv" not in manifest["files"]
    assert manifest["materialization"]["complete"] is True

    publish(client, 3, extra=_v5_objects())
    restored = _sync_results(client, environment=_no_transport_downloads(client))
    assert restored.returncode == 0, restored.stderr + restored.stdout
    assert "reused locally" in _plain_text(restored.stdout)
    assert (_results_dir(client) / "stage_a/big.tsv").read_bytes() == BIG_TSV


def test_v5_wrong_logical_sha256_fails_closed_and_keeps_existing_files(
    fake_genome_sync: FakeGenomeSync,
    publish,
) -> None:
    client = fake_genome_sync
    publish(client, extra=_v5_objects())
    assert _sync_results(client).returncode == 0
    local_manifest = client.destination / ".genome-manifest.json"
    manifest_before = _manifest(client)
    results = _results_dir(client)
    payloads_before = {
        path: (results / path).read_bytes()
        for path in ("stage_a/big.tsv", "stage_a/summary.json", "stage_b/table.json")
    }

    changed = BIG_TSV + b"chr2\t1\tC\tT\t0.10\n"
    lying = _encoded("stage_a/big.tsv", changed, logical_sha256=_sha256(b"not the content"))
    publish(client, 2, extra=_v5_objects(big=lying))
    failed = _sync_results(client)
    assert failed.returncode == 1
    assert (
        "decoded SHA-256 violates activated plan" in _plain_text(failed.stdout)
        and "/stage_a/big.tsv" in _plain_text(failed.stdout)
    ), failed.stdout + failed.stderr
    for path, content in payloads_before.items():
        assert (results / path).read_bytes() == content, path
    assert not (results / "stage_a/big.tsv.zst").exists()
    assert json.loads(local_manifest.read_text()) == manifest_before
    _assert_no_temp_left(client)


@pytest.mark.parametrize(
    ("label", "big", "stderr_fragment"),
    [
        (
            "decodes beyond logical_bytes",
            _encoded("stage_a/big.tsv", BIG_TSV, logical_bytes=len(BIG_TSV) - 1),
            "exceeds the activated logical size",
        ),
        (
            "truncated stream",
            _encoded(
                "stage_a/big.tsv",
                BIG_TSV,
                stored=zstd.compress(BIG_TSV, level=1)[:400],
            ),
            "not a valid zstd stream",
        ),
        (
            "corrupt frame",
            _encoded("stage_a/big.tsv", BIG_TSV, stored=b"broken" + zstd.compress(BIG_TSV)),
            "not a valid zstd stream",
        ),
        (
            "second frame after complete content",
            _encoded("stage_a/big.tsv", BIG_TSV, stored=zstd.compress(BIG_TSV) + zstd.compress(b"")),
            "trailing data after zstd frame",
        ),
    ],
)
def test_v5_bad_transport_stream_fails_closed_at_decode(
    fake_genome_sync: FakeGenomeSync,
    publish,
    label: str,
    big: tuple[dict[str, object], bytes],
    stderr_fragment: str,
) -> None:
    # The manifest's stored digest is built from these exact bytes, so download
    # verification passes and only the decode can catch the defect.
    client = fake_genome_sync
    publish(client, extra=_v5_objects(big=big))

    failed = _sync_results(client)
    assert failed.returncode == 1, label
    assert (
        "zstd transport object failed to decode" in _plain_text(failed.stdout)
        and "/stage_a/big.tsv" in _plain_text(failed.stdout)
    ), failed.stdout + failed.stderr
    assert stderr_fragment in failed.stderr, failed.stderr
    assert not list(client.destination.rglob("big.tsv"))
    assert not list(client.destination.rglob("big.tsv.zst"))
    assert not (client.destination / ".genome-manifest.json").exists()
    _assert_no_temp_left(client)


@pytest.mark.parametrize("schema", ["donor-root-export-manifest/v2", ROOT_V4])
def test_superseded_root_refused_before_download(fake_genome_sync, publish, schema):
    client = fake_genome_sync
    publish(client)
    _write_results_snapshot(client, [_plain("stage_a/result.tsv", b"old")], schema=schema)
    failed = _sync_results(client)
    assert failed.returncode != 0
    assert "results root manifest has an unexpected schema" in failed.stderr
    assert not (client.destination / "results" / ASSAY).exists()
    assert not (client.destination / ".genome-manifest.json").exists()


def test_superseded_completion_refused_even_with_native_results(fake_genome_sync, publish):
    client = fake_genome_sync
    publish(client)
    remote = Path(client.environment["FAKE_B2_ROOT"]) / client.donor / "results" / ASSAY
    marker = remote / "_COMPLETE.json"
    obj = json.loads(marker.read_text())
    obj["schema_version"] = "donor-results-completion/v4"
    marker.write_text(json.dumps(obj))
    for args in [("--dry-run",), ()]:
        failed = _sync_results(client, *args)
        assert failed.returncode != 0 and "refusing downgrade" in failed.stderr
        assert not (client.destination / "results" / ASSAY).exists()
        assert not (client.destination / ".genome-manifest.json").exists()


@pytest.mark.parametrize(
    ("objects", "schema", "stderr_fragment"),
    [
        (
            [_plain("stage_a/big.tsv", BIG_TSV), _encoded("stage_a/big.tsv", BIG_TSV)],
            ROOT_V5,
            "results logical path collides with another object",
        ),
        (
            [_encoded("stage_a/x", b"x" * 100), _encoded("stage_a/x.zst", b"y" * 100)],
            ROOT_V5,
            "results logical path collides with another object",
        ),
        (
            [_encoded("stage_a/big.tsv", BIG_TSV, logical_path="stage_a/other.tsv")],
            ROOT_V5,
            "transport path is not its logical path plus .zst",
        ),
        (
            [_encoded("manifest.json", b"{}" * 50)],
            ROOT_V5,
            "encodes a reserved name",
        ),
        (
            [_encoded("stage_a/big.tsv", BIG_TSV, encoding="gzip")],
            ROOT_V5,
            "unsupported transport encoding",
        ),
        (
            [_encoded("stage_a/big.tsv", BIG_TSV)],
            ROOT_V4,
            "results root manifest has an unexpected schema",
        ),
    ],
    ids=[
        "plain-object-at-logical-path",
        "logical-path-names-stored-object",
        "path-not-logical-plus-gz",
        "reserved-name-encoded",
        "unsupported-encoding",
        "encoded-object-in-v3",
    ],
)
def test_v5_transport_invariant_violations_are_rejected(
    fake_genome_sync: FakeGenomeSync,
    publish,
    objects: list,
    schema: str,
    stderr_fragment: str,
) -> None:
    client = fake_genome_sync
    publish(client)
    _write_results_snapshot(client, objects, schema=schema)

    failed = _sync_results(client)
    assert failed.returncode == 1
    assert "violated the donor contract" in _plain_text(failed.stdout)
    assert stderr_fragment in failed.stderr, failed.stderr
    assert not (client.destination / "results" / ASSAY).exists()
    assert not (client.destination / ".genome-manifest.json").exists()


@pytest.mark.parametrize(
    ("transport_codec", "stderr_fragment"),
    [
        (DROP, "results root manifest has an unexpected schema"),
        ({"codec": "gzip", "level": 6}, "transport codec must be zstd level 1"),
    ],
    ids=["missing", "not-zstd"],
)
def test_v5_requires_a_zstd_transport_codec(
    fake_genome_sync: FakeGenomeSync,
    publish,
    transport_codec: object,
    stderr_fragment: str,
) -> None:
    client = fake_genome_sync
    publish(client)
    _write_results_snapshot(
        client, _v5_objects(), root_overrides={"transport_codec": transport_codec}
    )

    failed = _sync_results(client)
    assert failed.returncode == 1
    assert "violated the donor contract" in _plain_text(failed.stdout)
    assert stderr_fragment in failed.stderr, failed.stderr
    assert not (client.destination / ".genome-manifest.json").exists()


def _system_python3_older_than_310() -> str | None:
    """The engine runs embedded Python on the donor's first python3; on macOS that
    can be the stock /usr/bin/python3 (3.9). Return it when it is pre-3.10."""
    candidate = Path("/usr/bin/python3")
    if not candidate.exists():
        return None
    probe = subprocess.run(
        [str(candidate), "-c", "import sys; print(sys.version_info < (3, 10))"],
        capture_output=True,
        text=True,
        check=False,
    )
    return str(candidate) if probe.stdout.strip() == "True" else None


def test_repeat_v5_sync_runs_on_a_pre_310_system_python3(
    fake_genome_sync: FakeGenomeSync,
    publish,
    tmp_path: Path,
) -> None:
    # Regression: an unquoted `str | None` annotation in the local-index step made
    # every repeat sync into a non-empty folder die with TypeError on Python 3.9.
    stock = _system_python3_older_than_310()
    if stock is None:
        pytest.skip("no pre-3.10 system python3 on this machine")
    client = fake_genome_sync
    shim = tmp_path / "stock-python"
    shim.mkdir()
    (shim / "python3").symlink_to(stock)
    environment = {
        **client.environment,
        "PATH": f"{shim}{os.pathsep}{client.environment['PATH']}",
    }
    publish(client, extra=_v5_objects())
    first = _sync_results(client, environment=environment)
    assert first.returncode == 0, first.stderr + first.stdout
    repeated = _sync_results(client, environment=environment)
    assert repeated.returncode == 0, repeated.stderr + repeated.stdout
    assert "0 new · 0 updated" in _plain_text(repeated.stdout)
    assert (_results_dir(client) / "stage_a/big.tsv").read_bytes() == BIG_TSV


def test_results_refresh_and_nested_bundle_names(fake_genome_sync, publish):
    from conftest import _write_lab_snapshot

    client = fake_genome_sync
    bucket = Path(client.environment["FAKE_B2_ROOT"])
    suffix = "stage_a/bundles/x.tsv"
    lab = f"labs/{ASSAY}/current/run/bundles/sample[1]{{v}}.bam"
    _write_lab_snapshot(bucket, client.donor, {lab: b"one"})
    publish(client, extra=[_plain(suffix, b"one")])
    _setup(client)
    assert _sync_results(client).returncode == 0
    publish(client, 2, extra=[_plain(suffix, b"two")])
    result = _sync_results(client, "--prune")
    assert result.returncode == 0, result.stdout + result.stderr
    assert (client.destination / lab).read_bytes() == b"one"
    assert (_results_dir(client) / suffix).read_bytes() == b"two"
    assert _manifest(client)["schema"] == 8
    _write_lab_snapshot(bucket, client.donor, {lab: b"two"})
    _setup(client)
    assert (client.destination / lab).read_bytes() == b"two"


def test_prune_through_tee_still_asks_on_terminal(fake_genome_sync, tmp_path, publish):
    client = fake_genome_sync
    publish(client, extra=[_plain("stage_a/old", b"keep")])
    assert _sync_results(client).returncode == 0
    publish(client, 2, extra=[_plain("stage_a/new", b"new")])
    child = pexpect.spawn(
        "bash",
        ["-c", '"$1" --dest "$2" --only results --prune "$3" | tee "$4"', "test",
         str(client.command), str(client.destination), client.donor, str(tmp_path / "preview.log")],
        env={**client.environment, **SETUP_KEYS}, encoding="utf-8", timeout=15,
    )
    child.expect(r"Apply this verified update\?.*\[Y/n\]")
    child.sendline("n")
    child.expect("Report closed. Run genome-sync sync --only results.")
    child.expect(pexpect.EOF)
    child.close()
    assert child.exitstatus == 0
    assert (_results_dir(client) / "stage_a/old").read_bytes() == b"keep"


@pytest.mark.parametrize(
    "extra_env",
    [
        {"B2_APPLICATION_KEY_ID": "other-id", "B2_APPLICATION_KEY": "other-secret"},
        {"B2_APPLICATION_KEY_ID": "other-id"},
        {"B2_APPLICATION_KEY": "other-secret"},
    ],
    ids=["both", "key-id-only", "app-key-only"],
)
@pytest.mark.parametrize(
    "args",
    [(), ("sync", "--yes"), ("--only", "lab", "--yes"), ("--dest", "/tmp/other", "--yes")],
    ids=["bare", "explicit-sync", "implicit-options", "dest-without-donor"],
)
def test_sync_without_donor_refuses_environment_keys(
    fake_genome_sync: FakeGenomeSync,
    extra_env: dict[str, str],
    args: tuple[str, ...],
) -> None:
    client = fake_genome_sync
    _setup(client)
    remote = Path(client.environment["FAKE_B2_ROOT"])
    updated = {name: b"new-" + data for name, data in client.payloads.items()}
    _write_lab_snapshot(remote, client.donor, updated)
    before = {path: path.read_bytes() for path in client.destination.rglob("*") if path.is_file()}

    refused = _run(client, *args, environment={**client.environment, **extra_env})
    assert refused.returncode == 1
    assert "B2_APPLICATION_KEY_ID or B2_APPLICATION_KEY is set without a donor" in refused.stderr
    assert {path: path.read_bytes() for path in client.destination.rglob("*") if path.is_file()} == before

    # Explicit donor (one-off) with env keys and configured sync without env keys both still work.
    clean = _run(client, "sync", "--yes")
    assert clean.returncode == 0, clean.stderr + clean.stdout
    for name, data in updated.items():
        assert (client.destination / name).read_bytes() == data
