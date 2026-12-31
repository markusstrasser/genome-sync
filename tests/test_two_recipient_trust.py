"""Two-recipient packaged installer trust root E2E + fail-closed activation tests (P0-1)."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest
from conftest import (
    SETUP_KEYS,
    TEST_ACTIVE_KEY_ID,
    TEST_ACTIVE_SEED,
    TEST_BACKUP_KEY_ID,
    TEST_BACKUP_SEED,
    TEST_PUBKEYS,
    publish_generation,
    publish_withdrawal,
    withdrawn,
)

from genome_sync import cli, config, invites, store, wire
from genome_sync.invites import Grant
from genome_sync.storage import DB, EVIDENCE_GUIDE, GUIDE, REPORT, Refused

REPO_ROOT = Path(__file__).resolve().parents[1]
ROGUE_SEED = bytes.fromhex("9192939495969798999a9b9c9d9e9fa0a1a2a3a4a5a6a7a8a9aaabacadaeafb0")
ROGUE_PUB_HEX = wire.ed25519_public_key(ROGUE_SEED).hex()


def _load_build_package():
    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    try:
        import build_package
    finally:
        sys.path.pop(0)
    return build_package


@pytest.fixture(scope="module")
def packaged_runtime(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Build ONE real packaged layout pinning the unified operator publisher keyset."""
    build_package = _load_build_package()
    work = tmp_path_factory.mktemp("packaged-installer")
    try:
        _, runtime = build_package.stage(work, "test-two-recipient", pubkeys=TEST_PUBKEYS)
    except SystemExit as exc:
        pytest.skip(f"packaged runtime requires managed CPython: {exc}")
    return runtime / "bin" / "python3"


_HARNESS = r"""
import json, os, shutil, sys
from pathlib import Path
from genome_sync import cli, invites, store, sync
from genome_sync.storage import Refused, sha

class OfflineRemote:
    def __init__(self, donor, key_id, application_key, *, jobs=1):
        assert key_id and application_key
        self.root = Path(os.environ["FAKE_B2_ROOT"])
        self.donor = donor

    def sizes(self):
        base = self.root / self.donor
        if not base.is_dir():
            return {}
        return {p.relative_to(base).as_posix(): p.stat().st_size for p in base.rglob("*") if p.is_file()}

    def _object(self, name):
        if name not in self.sizes():
            raise Refused(f"B2 missing {name}")
        return self.root / self.donor / name

    def read(self, name):
        data = self._object(name).read_bytes()
        if name == "CURRENT.json":
            self.current_id = sha(data)
        return data

    def current_unchanged(self):
        return sha((self.root / self.donor / "CURRENT.json").read_bytes()) == self.current_id

    def fetch(self, name, path, progress):
        shutil.copyfile(self._object(name), path)
        progress(path.stat().st_size)

sync.Remote = OfflineRemote

if invite_spec := os.environ.get("TEST_GRANT_JSON"):
    spec = json.loads(invite_spec)
    grant = invites.Grant(**spec)
    invites.redeem = lambda code: grant
    invites.verify_scope = lambda g: None

cli.main(sys.argv[1:])
"""


def _run_packaged(
    runtime_python: Path,
    *args: str,
    home: Path,
    remote_root: Path,
    grant: dict[str, object] | None = None,
    stdin: str = "",
    extra_env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    env = {
        "HOME": str(home),
        "PATH": "/usr/bin:/bin:/usr/sbin:/sbin",
        "XDG_CONFIG_HOME": str(home / "config"),
        "XDG_STATE_HOME": str(home / "state"),
        "FAKE_B2_ROOT": str(remote_root),
        cli.DISABLE_VARIABLE: "1",
        **(extra_env or {}),
    }
    if grant is not None:
        env["TEST_GRANT_JSON"] = json.dumps(grant)
    return subprocess.run(
        [str(runtime_python), "-I", "-c", _HARNESS, *args],
        input=stdin,
        text=True,
        capture_output=True,
        env=env,
        check=False,
    )


def test_two_recipients_share_one_packaged_installer_end_to_end(
    packaged_runtime: Path, tmp_path: Path
) -> None:
    """Two distinct recipients activate, sync Gen 1, withdraw, and sync Gen 2 replacement on ONE packaged installer.
    A third recipient signed by an unpinned key is refused at both activate and sync."""
    # Sanity check: the packaged runtime really has PINNED_OPERATOR_KEYS embedded (no env var needed).
    probe = subprocess.run(
        [str(packaged_runtime), "-I", "-c", "import json; from genome_sync import store; print(json.dumps(store.PINNED_OPERATOR_KEYS, sort_keys=True))"],
        capture_output=True,
        text=True,
        env={"HOME": str(tmp_path), "PATH": "/usr/bin:/bin"},
        check=True,
    )
    assert json.loads(probe.stdout) == TEST_PUBKEYS

    remote = tmp_path / "b2"
    home_a, home_b, home_c = tmp_path / "home-a", tmp_path / "home-b", tmp_path / "home-c"
    dest_a, dest_b, dest_c = home_a / "Genome", home_b / "Genome", home_c / "Genome"
    for h in (home_a, home_b, home_c):
        h.mkdir()

    # Recipient A activates with full operator pubkeys; Recipient B activates with rotated subset.
    grant_a = {"donor": "donor-alpha", "key_id": "b2-key-alpha", "application_key": "app-secret-alpha", "pubkeys": TEST_PUBKEYS}
    grant_b = {
        "donor": "donor-beta",
        "key_id": "b2-key-beta",
        "application_key": "app-secret-beta",
        "pubkeys": {TEST_BACKUP_KEY_ID: TEST_PUBKEYS[TEST_BACKUP_KEY_ID]},
    }
    res_a = _run_packaged(packaged_runtime, "activate", "--code-stdin", "-d", str(dest_a),
                          home=home_a, remote_root=remote, grant=grant_a, stdin="GS1.alpha.END\n")
    assert res_a.returncode == 0, res_a.stdout + res_a.stderr
    res_b = _run_packaged(packaged_runtime, "activate", "--code-stdin", "-d", str(dest_b),
                          home=home_b, remote_root=remote, grant=grant_b, stdin="GS1.beta.END\n")
    assert res_b.returncode == 0, res_b.stdout + res_b.stderr

    # Negative control at activate: Recipient C with unpinned key (both unknown key_id and mismatched hex for active key_id).
    for bad_pubkeys in ({"rogue-op": ROGUE_PUB_HEX}, {TEST_ACTIVE_KEY_ID: ROGUE_PUB_HEX}):
        grant_c = {"donor": "donor-rogue", "key_id": "b2-key-rogue", "application_key": "app-secret-rogue", "pubkeys": bad_pubkeys}
        res_c = _run_packaged(packaged_runtime, "activate", "--code-stdin", "-d", str(dest_c),
                              home=home_c, remote_root=remote, grant=grant_c, stdin="GS1.rogue.END\n")
        assert res_c.returncode != 0 and "pinned operator keys" in res_c.stderr
        assert not (home_c / "config/genome-sync/config.json").exists()
        assert not (home_c / "config/genome-sync/operator-keys.json").exists()

    # Publish Gen 1 for Recipient A (signed with active key) and Recipient B (signed with rotated backup key + unaligned movie).
    gen1_a = publish_generation(
        remote, donor="donor-alpha", generation=1, control_seq=1,
        key_id=TEST_ACTIVE_KEY_ID, seed=TEST_ACTIVE_SEED,
        report_text="Alpha Gen 1\n",
    )
    gen1_b = publish_generation(
        remote, donor="donor-beta", generation=1, control_seq=1,
        key_id=TEST_BACKUP_KEY_ID, seed=TEST_BACKUP_SEED,
        report_text="Beta Gen 1\n",
        labs={"labs/sr_1/reads.unaligned.bam": ("sr_1", b"RAW-HIFI-MOVIE-BYTES", None)},
    )

    for home, dest, expected_report in ((home_a, dest_a, "Alpha Gen 1"), (home_b, dest_b, "Beta Gen 1")):
        synced = _run_packaged(packaged_runtime, "sync", "--yes", home=home, remote_root=remote)
        assert synced.returncode == 0, synced.stdout + synced.stderr
        assert expected_report in (dest / REPORT).read_text(encoding="utf-8")
        verified = _run_packaged(packaged_runtime, "local", "verify", str(dest), home=home, remote_root=remote)
        assert verified.returncode == 0, verified.stdout + verified.stderr
        queried = _run_packaged(
            packaged_runtime, "query", "--strict-open", str(dest),
            home=home, remote_root=remote, stdin="SELECT claim_id FROM clinical_findings",
        )
        assert queried.returncode == 0, queried.stdout + queried.stderr
        assert json.loads(queried.stdout)["rows"] == [{"claim_id": "acmg/sf/BRCA1"}]
        guide = (dest / GUIDE).read_text(encoding="utf-8")
        assert len(guide.encode("utf-8")) <= wire.START_HERE_MAX_BYTES
        assert "donor_cli" in guide and "kmer_sentinel" in guide
        evidence_md = (dest / EVIDENCE_GUIDE).read_text(encoding="utf-8")
        assert "engine.reads.donor_cli" in evidence_md and "--partner" in evidence_md and "--ploidy" in evidence_md
        assert "--reference-digest" in evidence_md and "--verify-full-sha256" in evidence_md
        assert "cannot check unaligned HiFi movie BAMs" in evidence_md and "engine.ingest.late_fusion" in evidence_md

    # Client upgrade refreshes a stale client-written DEFAULT_EVIDENCE_MD when manifest supplies none.
    stale_default = b"# Evidence & Schema Reference\n\nOld default text.\n"
    (dest_a / EVIDENCE_GUIDE).write_bytes(stale_default)
    assert _run_packaged(packaged_runtime, "sync", "--yes", home=home_a, remote_root=remote).returncode == 0
    assert (dest_a / EVIDENCE_GUIDE).read_text(encoding="utf-8") == store.DEFAULT_EVIDENCE_MD

    assert (dest_b / "labs/sr_1/reads.unaligned.bam").read_bytes() == b"RAW-HIFI-MOVIE-BYTES"

    # Negative control at sync: Recipient C release signed by unpinned rogue key is refused on sync.
    publish_generation(
        remote, donor="donor-rogue", generation=1, control_seq=1,
        key_id="rogue-op", seed=ROGUE_SEED,
        report_text="Rogue Gen 1\n",
    )
    rogue_sync = _run_packaged(
        packaged_runtime, "sync", "--yes", "-d", str(dest_c), "donor-rogue",
        home=home_c, remote_root=remote, extra_env=SETUP_KEYS,
    )
    assert rogue_sync.returncode != 0
    assert not (dest_c / REPORT).exists() and not list(dest_c.rglob(DB))

    # Withdraw both A (with active key) and B (with backup key) -> both wipe active DB/report & withhold query.
    wd_a = withdrawn(1, gen1_a["manifest_sha256"], "recalled alpha")
    wd_b = withdrawn(1, gen1_b["manifest_sha256"], "recalled beta")
    publish_withdrawal(
        remote, donor="donor-alpha", control_seq=2, minimum_generation=2,
        withdrawn_generations=[wd_a], key_id=TEST_ACTIVE_KEY_ID, seed=TEST_ACTIVE_SEED,
    )
    publish_withdrawal(
        remote, donor="donor-beta", control_seq=2, minimum_generation=2,
        withdrawn_generations=[wd_b], key_id=TEST_BACKUP_KEY_ID, seed=TEST_BACKUP_SEED,
    )
    for home, dest in ((home_a, dest_a), (home_b, dest_b)):
        synced = _run_packaged(packaged_runtime, "sync", "--yes", home=home, remote_root=remote)
        assert synced.returncode == 0, synced.stdout + synced.stderr
        st = json.loads(_run_packaged(packaged_runtime, "local", "status", str(dest), home=home, remote_root=remote).stdout)
        assert st["status"] == "WITHDRAWN"
        assert not (dest / REPORT).exists() and not list(dest.rglob(DB))
        held = _run_packaged(packaged_runtime, "query", str(dest), home=home, remote_root=remote, stdin="SELECT 1")
        assert held.returncode == 3 and "WITHHELD" in held.stderr

    # Replacement Gen 2 for both A (cross-rotated to backup key!) and B (cross-rotated to active key!).
    publish_generation(
        remote, donor="donor-alpha", generation=2, control_seq=3, minimum_generation=2,
        withdrawn_generations=[wd_a], key_id=TEST_BACKUP_KEY_ID, seed=TEST_BACKUP_SEED,
        report_text="Alpha Replacement Gen 2\n",
    )
    publish_generation(
        remote, donor="donor-beta", generation=2, control_seq=3, minimum_generation=2,
        withdrawn_generations=[wd_b], key_id=TEST_ACTIVE_KEY_ID, seed=TEST_ACTIVE_SEED,
        report_text="Beta Replacement Gen 2\n",
    )
    for home, dest, expected_report in (
        (home_a, dest_a, "Alpha Replacement Gen 2"),
        (home_b, dest_b, "Beta Replacement Gen 2"),
    ):
        synced = _run_packaged(packaged_runtime, "sync", "--yes", home=home, remote_root=remote)
        assert synced.returncode == 0, synced.stdout + synced.stderr
        assert expected_report in (dest / REPORT).read_text(encoding="utf-8")
        assert _run_packaged(packaged_runtime, "local", "verify", str(dest), home=home, remote_root=remote).returncode == 0
        queried = _run_packaged(
            packaged_runtime, "query", "--strict-open", str(dest),
            home=home, remote_root=remote, stdin="SELECT 1 AS ok",
        )
        assert queried.returncode == 0 and json.loads(queried.stdout)["rows"] == [{"ok": 1}]

    # Untrusted withdrawal uploaded for Recipient A is rejected on sync, preserving Gen 2 intact.
    publish_withdrawal(
        remote, donor="donor-alpha", control_seq=4, minimum_generation=3,
        withdrawn_generations=[wd_a], key_id="rogue-op", seed=ROGUE_SEED,
    )
    bad_wd = _run_packaged(packaged_runtime, "sync", "--yes", home=home_a, remote_root=remote)
    assert bad_wd.returncode != 0
    assert "Alpha Replacement Gen 2" in (dest_a / REPORT).read_text(encoding="utf-8")


def test_activate_fails_closed_when_pinned_keys_disagree_with_grant(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """In-process positive control: _activate refuses unpinned invitation keys before writing config.json."""
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "cfg"))
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state"))
    monkeypatch.setattr(store, "PINNED_OPERATOR_KEYS", dict(TEST_PUBKEYS))
    monkeypatch.setattr(invites, "verify_scope", lambda grant: None)

    for bad in ({"rogue": ROGUE_PUB_HEX}, {TEST_ACTIVE_KEY_ID: ROGUE_PUB_HEX}):
        grant = Grant("donor-x", "kid", "secret", pubkeys=bad)
        monkeypatch.setattr(cli, "_redeem", lambda _stdin, g=grant: g)
        with pytest.raises(Refused, match="pinned operator keys"):
            cli._activate(["--code-stdin", "-d", str(tmp_path / "dest-bad")])
        assert config.load() is None
        assert not (config.folder() / store.OPERATOR_KEYS_FILE).exists()
        with pytest.raises(Refused, match="pinned operator keys"):
            store.save_enrolled_pubkeys(bad)

    # Matching subset succeeds and writes config.
    good = Grant("donor-x", "kid", "secret", pubkeys={TEST_ACTIVE_KEY_ID: TEST_PUBKEYS[TEST_ACTIVE_KEY_ID]})
    monkeypatch.setattr(cli, "_redeem", lambda _stdin: good)
    cli._activate(["--code-stdin", "-d", str(tmp_path / "dest-good")])
    saved = config.load()
    assert saved is not None and saved.donor == "donor-x"

    # Renewal with grant.pubkeys=None succeeds when PINNED_OPERATOR_KEYS is present.
    renewal = Grant("donor-x", "kid-2", "secret-2", pubkeys=None)
    monkeypatch.setattr(cli, "_redeem", lambda _stdin: renewal)
    cli._activate(["--code-stdin", "-d", str(tmp_path / "dest-good")])
    saved2 = config.load()
    assert saved2 is not None and saved2.key_id == "kid-2"

    # build_package.stage rejects empty pubkeys dict.
    build_package = _load_build_package()
    with pytest.raises(wire.Refused):
        build_package.stage(tmp_path / "empty-stage", "test-rev", pubkeys={})
