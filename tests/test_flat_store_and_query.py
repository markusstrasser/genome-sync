"""One donor folder from end to end: sync, external floor, withdrawal, original reads and stateless query."""

from __future__ import annotations

import errno
import json
import os
import shutil
import subprocess
import sys
import tempfile
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pytest
from conftest import (
    DEFAULT_ASSAY,
    SETUP_KEYS,
    TEST_ACTIVE_KEY_ID,
    TEST_BACKUP_KEY_ID,
    TEST_BACKUP_SEED,
    TEST_PUBKEYS,
    FakeGenomeSync,
    publish_generation,
    publish_withdrawal,
    run_cli,
    sign_current,
    withdrawn,
)

from genome_sync import config, query, storage, store, summary, sync, wire
from genome_sync.storage import (
    DB,
    EVIDENCE_GUIDE,
    GENERATIONS_DIR,
    GUIDE,
    REPORT,
    RETAINED_DIR,
    STATE_DIR,
    Refused,
    encode,
    sha,
)

CRAM, CRAI = "labs/sr_1/reads.cram", "labs/sr_1/reads.cram.crai"


@pytest.fixture
def client(fake_genome_sync, monkeypatch) -> FakeGenomeSync:
    monkeypatch.setenv("XDG_STATE_HOME", fake_genome_sync.environment["XDG_STATE_HOME"])
    return fake_genome_sync


@pytest.fixture
def remote(client) -> Path:
    return Path(client.environment["FAKE_B2_ROOT"])


def _run_sync(client, *args: str, env: dict[str, str] | None = None, ok: bool = True) -> subprocess.CompletedProcess[str]:
    run = run_cli(client, "sync", "--yes", "-d", str(client.destination), *args, client.donor, env={**SETUP_KEYS, **(env or {})})
    assert (run.returncode == 0) is ok, f"STDOUT:\n{run.stdout}\nSTDERR:\n{run.stderr}"
    return run


def _query(client, sql: str, *args: str) -> subprocess.CompletedProcess[str]:
    return run_cli(client, "query", str(client.destination), *args, stdin=sql)


def _rows(client, sql: str, *args: str) -> list[dict]:
    run = _query(client, sql, *args)
    assert run.returncode == 0, run.stderr
    return json.loads(run.stdout)["rows"]


def _state(client) -> dict:
    state = store.load_local_state(client.destination)
    assert state is not None
    return state


def _installed(client) -> tuple[int, str, str]:
    state = _state(client)
    return state["active_generation"], state["active_plan_sha256"], state["active_db_sha256"]


def _activate(root: Path, published: dict):
    return store.activate_generation(
        root, published["raw_current"], published["raw_manifest"], published["folder"], pubkeys=TEST_PUBKEYS
    )


# --- sync, verify and query


def test_sync_verify_and_a_query_that_writes_nothing(client):
    root = client.destination
    _run_sync(client)
    assert (root / REPORT).is_file() and (root / EVIDENCE_GUIDE).is_file()
    guide = (root / GUIDE).read_text(encoding="utf-8")
    assert len(guide.encode()) <= wire.START_HERE_MAX_BYTES
    for part in ("[EVIDENCE.md](EVIDENCE.md)", "Precedence:", "offline — checks local withdrawals", "gene_dossier",
                 "SET disabled_optimizers='statistics_propagation,common_subplan';"):
        assert part in guide
    state = _state(client)
    assert (state["status"], state["active_generation"]) == ("ACTIVE", 1)
    folder = store.generation_dir(root, state["active_prefix"])
    assert (folder.stat().st_mode & 0o777, (folder / DB).stat().st_mode & 0o777) == (0o555, 0o444)
    floor = store.load_floor(client.donor)
    assert floor is not None and floor["highest_control_seq"] == 1

    verify = subprocess.run(
        [str(client.command), "local", "verify", str(root)], env=client.environment, text=True, capture_output=True, check=True
    )
    assert json.loads(verify.stdout)["generation"] == 1

    def control() -> dict[str, bytes]:
        return {path.name: path.read_bytes() for path in store.state_dir(root).iterdir() if path.is_file()}

    before = control()
    run = _query(client, "SELECT claim_id, status FROM clinical_findings")
    payload = json.loads(run.stdout)
    assert payload["rows"] == [{"claim_id": "acmg/sf/BRCA1", "status": "value"}]
    freshness = payload["freshness"]
    assert (freshness["generation"], freshness["control_seq"], freshness["offline"]) == (1, 1, True)
    assert "offline query" in freshness["warning"] and "offline query" in run.stderr
    assert control() == before


def test_dry_run_and_a_second_sync_at_the_same_time_change_nothing(client):
    assert "dry run" in _run_sync(client, "--dry-run").stdout
    assert not client.destination.exists()
    stage = client.destination / GENERATIONS_DIR / ".staging-g2-abcdef012345"
    download = client.destination / STATE_DIR / "download-active"
    for folder in (stage, download):
        folder.mkdir(parents=True)
    with store.sync_lock(client.destination):
        assert "already running" in _run_sync(client, ok=False).stderr
    assert stage.is_dir() and download.is_dir()


def test_a_delivery_that_waits_for_its_first_release(client, remote, monkeypatch):
    monkeypatch.setenv("XDG_CONFIG_HOME", client.environment["XDG_CONFIG_HOME"])
    config.save(config.Config(client.donor, str(client.destination), "fake-id", "fake-key"))
    (remote / client.donor / "CURRENT.json").write_bytes(sign_current(control_seq=1, minimum_generation=0))
    waiting = run_cli(client, "sync", "--yes")
    assert waiting.returncode == 0 and "Remote status is WAITING" in waiting.stdout, waiting.stderr
    publish_generation(remote, control_seq=2)
    assert run_cli(client, "sync", "--yes").returncode == 0
    assert _state(client)["active_generation"] == 1


def test_a_routine_upgrade_keeps_the_installed_release_until_the_next_one_is_complete(client, remote):
    root = client.destination
    _run_sync(client)
    old = _state(client)
    report = (root / REPORT).read_bytes()
    publish_generation(remote, generation=2, report_text="Donor Report Gen 2\n")
    _run_sync(client, "--only", "results", env={"FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "donor_report.txt"}, ok=False)

    state = _state(client)
    assert (state["status"], state["active_prefix"]) == ("ACTIVE", old["active_prefix"])
    assert state["unresolved_control"]["target_generation"] == 2
    assert (root / REPORT).read_bytes() == report and "DO NOT CITE" not in (root / GUIDE).read_text(encoding="utf-8")
    freshness = json.loads(_query(client, "SELECT claim_id FROM clinical_findings").stdout)["freshness"]
    assert (freshness["generation"], freshness["update_available"]) == (1, True)

    _run_sync(client, "--only", "results")
    state = _state(client)
    assert state["active_generation"] == 2 and state["unresolved_control"] is None
    assert [path.name for path in (root / GENERATIONS_DIR).iterdir()] == [state["active_prefix"]] == state["owned_generations"]
    assert json.loads(_query(client, "SELECT 1").stdout)["freshness"]["update_available"] is False


# --- signatures, rollback and the external floor


def test_a_tampered_control_and_a_rollback_are_refused(client, remote):
    control = remote / client.donor / "CURRENT.json"
    _run_sync(client)
    first = control.read_bytes()
    envelope = json.loads(first)
    envelope["sig_hex"] = ("f" if envelope["sig_hex"][0] != "f" else "0") + envelope["sig_hex"][1:]
    control.write_bytes(encode(envelope))
    _run_sync(client, ok=False)
    assert store.verify_local(client.destination, pubkeys=TEST_PUBKEYS)["generation"] == 1

    publish_generation(remote, generation=2)
    _run_sync(client, "--only", "results")
    control.write_bytes(first)  # an older control_seq
    assert "rollback" in _run_sync(client, "--only", "results", ok=False).stderr
    # The same control_seq with other bytes.
    publish_generation(remote, generation=2, notices=[{"notice_id": "n", "severity": "info", "text": "conflicting bytes"}])
    assert "conflict" in _run_sync(client, "--only", "results", ok=False).stderr
    assert _state(client)["control_seq"] == 2


def test_the_floor_detects_a_folder_restored_from_a_backup(client, remote, tmp_path):
    root, backup = client.destination, tmp_path / "timemachine"
    _run_sync(client)
    shutil.copytree(root, backup)
    publish_generation(remote, generation=2)
    _run_sync(client, "--only", "results")
    storage.remove_tree(root)
    shutil.copytree(backup, root)
    with pytest.raises(Refused, match="anti-rollback floor"):
        store.verify_local(root, pubkeys=TEST_PUBKEYS)
    held = _query(client, "SELECT * FROM clinical_findings")
    assert held.returncode == 3 and "QUERY WITHHELD" in held.stderr and "anti-rollback floor" in held.stderr


def test_a_generation_is_never_rebound_or_brought_back(client, remote, tmp_path):
    _run_sync(client)
    first = _state(client)["active_manifest_sha256"]
    publish_generation(remote, control_seq=2, report_text="Forged Gen 1 report\n")
    _run_sync(client, "--only", "results", ok=False)
    publish_withdrawal(remote, control_seq=2, minimum_generation=2, withdrawn_generations=[withdrawn(1, first)])
    _run_sync(client, "--only", "results")
    assert _state(client)["status"] == "WITHDRAWN"

    again = sign_current(control_seq=3, active=(1, first))
    with pytest.raises(Refused, match="minimum_generation rollback|anti-rollback floor"):
        store.accept_control(client.destination, again, pubkeys=TEST_PUBKEYS)
    with pytest.raises(Refused, match="anti-rollback floor"):  # The floor also covers a new folder.
        store.accept_control(tmp_path / "fresh", again, pubkeys=TEST_PUBKEYS)


def test_the_floor_refuses_other_bytes_with_the_same_control_seq(client, tmp_path):
    versions = [
        sign_current("other", control_seq=1, minimum_generation=0, notices=[{"notice_id": "n", "severity": "info", "text": text}])
        for text in ("version A", "version B")
    ]
    store.accept_control(tmp_path / "a", versions[0], pubkeys=TEST_PUBKEYS)
    floor = store.load_floor("other")
    assert floor is not None and floor["last_current_sha256"] == sha(versions[0])
    with pytest.raises(Refused, match="anti-rollback floor conflict"):
        store.accept_control(tmp_path / "b", versions[1], pubkeys=TEST_PUBKEYS)


def test_a_revoked_key_needs_the_floor(client, remote):
    root = client.destination
    _run_sync(client)
    backup_only = {TEST_BACKUP_KEY_ID: TEST_PUBKEYS[TEST_BACKUP_KEY_ID]}
    with pytest.raises(Refused, match="unknown signing key_id"):
        store.verify_local(root, pubkeys=backup_only)
    publish_generation(remote, generation=2, key_id=TEST_BACKUP_KEY_ID, seed=TEST_BACKUP_SEED)
    _run_sync(client, "--only", "results", env={"GENOME_SYNC_OPERATOR_KEYS": json.dumps(backup_only)})
    assert store.verify_local(root, pubkeys=backup_only)["generation"] == 2

    store.floor_path(client.donor).unlink()
    active_only = {TEST_ACTIVE_KEY_ID: TEST_PUBKEYS[TEST_ACTIVE_KEY_ID]}
    with pytest.raises(Refused, match="no external anti-rollback floor"):
        store.load_local_current(root, pubkeys=active_only, expected_donor_id=client.donor, allow_untrusted_prior=True)


def test_the_withdrawal_epoch_never_goes_back(client, tmp_path):
    def publish(name: str, generation: int, epoch: int, ledger: str) -> dict:
        return publish_generation(tmp_path / name, generation=generation, withdrawal_epoch=epoch,
                                  applied_ledger_sha256=ledger * 64, compress_db=False)

    root = tmp_path / "home"
    _activate(root, publish("first", 1, 7, "c"))
    with pytest.raises(Refused, match="withdrawal_epoch rollback"):
        _activate(root, publish("rollback", 2, 3, "d"))
    with pytest.raises(Refused, match="applied_ledger_sha256 mismatch"):
        _activate(root, publish("mismatch", 2, 7, "e"))
    assert _activate(root, publish("next", 2, 8, "f"))["active_generation"] == 2
    floor = store.load_floor("tester")
    assert floor is not None and (floor["highest_withdrawal_epoch"], floor["highest_withdrawal_ledger_sha256"]) == (8, "f" * 64)


# --- withdrawal


@pytest.mark.parametrize(("manifest_schema", "file_schema"), [
    ("report-items/v2", "report-items/v3"), ("report-items/v3", "report-items/v2"),
])
def test_signed_manifest_must_match_report_schema(client, remote, manifest_schema, file_schema):
    source = publish_generation(remote, report_schema=file_schema)
    raw = (source["folder"] / "report_items.json").read_bytes()
    publish_generation(remote, report_schema=manifest_schema, extra_files={"report_items.json": raw})
    failed = _run_sync(client, ok=False)
    assert "report_items schema mismatch" in failed.stderr
    assert not (client.destination / REPORT).exists()


def test_v2_upgrade_to_v3_then_interrupted_withdrawal_and_replacement(client, remote, tmp_path):
    root = client.destination
    assays = [DEFAULT_ASSAY, {"assay_id": "lr_1", "platform": "pacbio_hifi", "calls_sha256": "4" * 64}]
    labs = {CRAM: ("sr_1", client.payloads[CRAM], client.payloads[CRAI])}
    files = {"sources/paper.pdf": b"reference", "survey.md": b"SECRET survey"}
    publish_generation(remote, report_schema="report-items/v2", assays=assays, labs=labs, extra_files=files, cas=True)
    _run_sync(client)
    assert store.verify_local(root, pubkeys=TEST_PUBKEYS)["generation"] == 1
    assert (root / "survey.md").read_bytes() == files["survey.md"]
    v2_guide = (root / GUIDE).read_text(encoding="utf-8")
    assert len(v2_guide.encode()) <= wire.START_HERE_MAX_BYTES and "status = 'value'" in v2_guide
    for v3_only in ("domain_assessment_state", "claim_status", "thin deterministic summary"):
        assert v3_only not in v2_guide
    log = tmp_path / "downloads"
    notices = [{"notice_id": "1", "severity": "warning", "text": "Check for updates."}]
    second = publish_generation(remote, generation=2, assays=assays, labs=labs, extra_files=files, cas=True,
                                report_text="SECRET report", notices=notices)
    _run_sync(client, env={"FAKE_B2_DOWNLOAD_LOG": str(log)})
    assert wire.CAS_PREFIX not in log.read_text()
    assert store.verify_local(root, pubkeys=TEST_PUBKEYS)["generation"] == 2
    folder = root / GENERATIONS_DIR / second["manifest_prefix"]
    assert (folder / "sources/paper.pdf").read_bytes() == files["sources/paper.pdf"]
    assert json.loads((folder / "report_items.json").read_bytes())["schema_version"] == "report-items/v3"
    assert (root / REPORT).read_bytes() == b"SECRET report"
    expected = wire.render_active_start_here(
        db_rel=(folder / DB).relative_to(root).as_posix(), report_name=REPORT,
        items_rel=(folder / "report_items.json").relative_to(root).as_posix(), evidence_guide=EVIDENCE_GUIDE,
        assays=["lr_1", "sr_1"], lab_paths=[CRAM, CRAI], notices=notices,
    ).encode()
    assert (root / GUIDE).read_bytes() == expected and len(expected) <= wire.START_HERE_MAX_BYTES

    publish_generation(remote, generation=3, assays=assays, withdrawn_generations=[withdrawn(2, second["manifest_sha256"])])
    failed = _run_sync(client, env={"FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "manifest.json"}, ok=False)
    assert "manifest.json" in failed.stderr
    assert _state(client)["status"] == "WITHDRAWN" and "WITHDRAWN" in (root / GUIDE).read_text()
    assert not folder.exists() and not (root / REPORT).exists() and not (root / "survey.md").exists()
    held = _query(client, "SELECT * FROM claims")
    assert held.returncode == 3 and "WITHHELD" in held.stderr
    assert all(b"SECRET" not in path.read_bytes() for path in root.rglob("*") if path.is_file())

    _run_sync(client)
    assert store.verify_local(root, pubkeys=TEST_PUBKEYS)["generation"] == 3
    assert _state(client)["status"] == "ACTIVE" and "WITHDRAWN" not in (root / GUIDE).read_text()
    assert (root / RETAINED_DIR / CRAM).read_bytes() == client.payloads[CRAM]
    assert all(b"SECRET" not in path.read_bytes() for path in root.rglob("*") if path.is_file())


def test_a_withdrawal_deletes_the_results_at_once_and_stays(client, remote, monkeypatch):
    root = client.destination
    _run_sync(client)
    first = _state(client)
    folder = store.generation_dir(root, first["active_prefix"])
    raw = publish_withdrawal(remote, control_seq=2, minimum_generation=2, notices=[],
                             withdrawn_generations=[withdrawn(1, first["active_manifest_sha256"], "wrong variant call")])
    assert "Remote status is WITHDRAWN" in _run_sync(client, "--dry-run", "--only", "results").stdout
    assert (folder / DB).is_file()

    # The report is gone before the state is committed.
    put, report_existed = store.put, []

    def spy(path, *args, **kwargs):
        if path == store.state_path(root):
            report_existed.append((root / REPORT).exists())
        put(path, *args, **kwargs)

    monkeypatch.setattr(store, "put", spy)
    for _ in range(2):  # Accepting the same bytes again changes nothing.
        assert store.accept_control(root, raw, pubkeys=TEST_PUBKEYS)["status"] == "WITHDRAWN"
        assert not folder.exists() and not (root / REPORT).exists()
    assert report_existed and not any(report_existed)
    guide = (root / GUIDE).read_text(encoding="utf-8")
    assert "WITHDRAWN" in guide and "wrong variant call" in guide and "[EVIDENCE.md](EVIDENCE.md)" in guide
    held = _query(client, "SELECT * FROM clinical_findings")
    assert held.returncode == 3 and "QUERY WITHHELD" in held.stderr


@pytest.mark.parametrize("sql", ["SELECT * FROM clinical_findings", "SELECT broken_column FROM clinical_findings"])
def test_a_withdrawal_during_the_sql_withholds_rows_and_sql_errors(client, remote, monkeypatch, sql):
    _run_sync(client)
    raw = publish_withdrawal(remote, control_seq=2, minimum_generation=2,
                             withdrawn_generations=[withdrawn(1, _state(client)["active_manifest_sha256"])])
    fetch = query._fetch_rows

    def withdraw_meanwhile(*args):
        try:
            return fetch(*args)
        finally:
            store.accept_control(client.destination, raw, pubkeys=TEST_PUBKEYS)

    monkeypatch.setattr(query, "_fetch_rows", withdraw_meanwhile)
    with pytest.raises(query.QueryWithheld, match="withdrawn"):
        query.run_query(client.destination, sql, pubkeys=TEST_PUBKEYS)


def test_notices_are_shown_and_block_only_the_release_they_name(client, remote, tmp_path):
    root = client.destination
    _run_sync(client)
    first = (1, _state(client)["active_manifest_sha256"])
    warning = {"notice_id": "n", "severity": "warning", "text": "Review PGx addendum"}
    accepted = store.accept_control(root, sign_current(control_seq=2, active=first, notices=[warning]), pubkeys=TEST_PUBKEYS)
    assert accepted["status"] == "ACTIVE" and "Review PGx addendum" in (root / GUIDE).read_text(encoding="utf-8")

    hold = {"notice_id": "n", "severity": "withdrawn", "text": "Hold pending review"}
    with pytest.raises(Refused, match="blocks active_generation 1"):
        store.accept_control(root, sign_current(control_seq=3, active=first, notices=[hold]), pubkeys=TEST_PUBKEYS)
    with pytest.raises(Refused, match="blocks active_generation 1"):
        _activate(tmp_path / "home", publish_generation(tmp_path / "held", donor="held", notices=[hold], compress_db=False))

    # A notice about generation 1 does not stop its replacement.
    recall = {**hold, "target_generation": 1}
    entries = [withdrawn(*first)]
    publish_withdrawal(remote, control_seq=3, minimum_generation=2, withdrawn_generations=entries, notices=[recall])
    _run_sync(client, "--only", "results")
    assert _state(client)["status"] == "WITHDRAWN"
    publish_generation(remote, generation=2, control_seq=4, withdrawn_generations=entries, notices=[recall])
    _run_sync(client, "--only", "results")
    assert _state(client)["status"] == "ACTIVE" and (root / REPORT).is_file()


def test_reclaim_removes_orphans_but_never_leaves_the_folder(client, tmp_path):
    root = client.destination
    _run_sync(client)
    orphan, stage = (root / GENERATIONS_DIR / name for name in ("g99-deadbeefcafe", ".staging-g2-deadbeef0000"))
    for folder in (orphan, stage):
        folder.mkdir()
        (folder / DB).write_bytes(b"left by a crash")
        store._chmod_readonly_tree(folder)
    assert store.reclaim_generations(root) == [orphan.name] and stage.exists()
    assert store.reclaim_generations(root, partials=True) == [stage.name]

    (tmp_path / "precious").mkdir()
    store.put(store.state_path(root), encode({**_state(client), "owned_generations": ["../../precious"]}))
    with pytest.raises(Refused, match="invalid generation prefix"):
        store.reclaim_generations(root)
    assert (tmp_path / "precious").is_dir()


# --- the guide and the comparison with the previous release


def test_the_guide_fits_its_budget():
    notices = [{"notice_id": str(n), "severity": "info", "text": "long notice " * 40} for n in range(5)]
    notices.append({"notice_id": "9", "severity": "warning", "text": "read this first"})
    current = {"notices": notices, "withdrawn_generations": [withdrawn(1, "0" * 64, "wrong call " * 40)]}
    state = {"active_prefix": "g1-abcdef012345", "assays": ["illumina_sr_primary", "pacbio_hifi_revio_01"]}
    paths = [f"labs/pacbio_hifi_revio_01/donor_long_sample.bam{end}" for end in ("", ".bai")]
    for status in store.VALID_STATUSES:
        guide = store.render_start_here(current, {**state, "status": status}, lab_paths=paths)
        assert len(guide.encode()) <= wire.START_HERE_MAX_BYTES and "[EVIDENCE.md](EVIDENCE.md)" in guide
    active = store.render_start_here(current, {**state, "status": "ACTIVE"}, lab_paths=paths)
    assert "read this first" in active and "more in `.genome-sync/CURRENT.json`" in active
    quiet = store.render_start_here({**current, "notices": []}, {**state, "status": "ACTIVE"}, lab_paths=paths)
    assert "pacbio_hifi_revio_01" in quiet and "## Notices" not in quiet

    worst = "🧬" * 200
    current = {
        "notices": [{"severity": "warning", "text": worst}] * 3,
        "withdrawn_generations": [withdrawn(n, "0" * 64, worst) for n in range(1, 4)],
    }
    for status in store.VALID_STATUSES:
        guide = store.render_start_here(current, {**state, "status": status}, lab_paths=paths)
        assert len(guide.encode()) <= wire.START_HERE_MAX_BYTES


def test_active_guide_follows_manifest_schema_across_v2_and_v3(client, remote):
    """Gen 1 v2 renders a v2-only guide (including on pre-v3 state.json and pending v3 upgrades), then switches on Gen 2 v3."""
    root = client.destination
    v1 = publish_generation(remote, report_schema=wire.REPORT_ITEMS_V2_SCHEMA, labs={
        CRAM: ("sr_1", client.payloads[CRAM], client.payloads[CRAI]),
    })
    _run_sync(client)
    assert _state(client)["active_report_items_schema"] == wire.REPORT_ITEMS_V2_SCHEMA

    def assert_v2_guide(text: str) -> None:
        assert len(text.encode()) <= wire.START_HERE_MAX_BYTES and "status = 'value'" in text
        for v3_only in ("domain_assessment_state", "claim_status", "thin deterministic summary"):
            assert v3_only not in text

    assert_v2_guide((root / GUIDE).read_text(encoding="utf-8"))

    # Simulate a Gen 1 v2 folder installed by an older wheel (no active_report_items_schema in state.json).
    legacy_state = {k: v for k, v in _state(client).items() if k != "active_report_items_schema"}
    store.put(store.state_path(root), encode(legacy_state))
    (root / REPORT).unlink()
    store.check_currency(root, pubkeys=TEST_PUBKEYS)
    assert (root / REPORT).is_file()
    assert_v2_guide((root / GUIDE).read_text(encoding="utf-8"))
    notice = {"notice_id": "n1", "severity": "warning", "text": "Stay on v2 guide"}
    store.accept_control(root, sign_current(control_seq=2, active=(1, v1["manifest_sha256"]), notices=[notice]), pubkeys=TEST_PUBKEYS)
    after_notice = (root / GUIDE).read_text(encoding="utf-8")
    assert_v2_guide(after_notice)
    assert "Stay on v2 guide" in after_notice and _state(client)["active_report_items_schema"] == wire.REPORT_ITEMS_V2_SCHEMA

    # Interrupted Gen 2 v3 upgrade and `--only lab` while v2 stays ACTIVE must keep the v2 guide.
    publish_generation(remote, generation=2, control_seq=3, report_schema=wire.REPORT_ITEMS_V3_SCHEMA, labs={
        CRAM: ("sr_1", b"UPDATED-READS", client.payloads[CRAI]),
    })
    _run_sync(client, "--only", "results", env={"FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "donor_report.txt"}, ok=False)
    assert _state(client)["status"] == "ACTIVE" and _state(client)["active_generation"] == 1
    assert_v2_guide((root / GUIDE).read_text(encoding="utf-8"))
    store.put(store.state_path(root), encode({k: v for k, v in _state(client).items() if k != "active_report_items_schema"}))
    _run_sync(client, "--only", "lab")
    assert_v2_guide((root / GUIDE).read_text(encoding="utf-8"))

    # Upgrading to Gen 2 v3 switches START_HERE.md to the B4 v3 guide.
    _run_sync(client, "--only", "results")
    assert _state(client)["active_generation"] == 2
    assert _state(client)["active_report_items_schema"] == wire.REPORT_ITEMS_V3_SCHEMA
    v3_guide = (root / GUIDE).read_text(encoding="utf-8")
    assert len(v3_guide.encode()) <= wire.START_HERE_MAX_BYTES
    for v3_part in ("domain_assessment_state", "claim_status = 'value'", "thin deterministic summary"):
        assert v3_part in v3_guide


def test_active_guide_rules_and_utf8_budget():
    def render(prefix: str, *, schema: str = wire.REPORT_ITEMS_V3_SCHEMA) -> str:
        return wire.render_active_start_here(
            db_rel=prefix + DB, report_name=REPORT, items_rel="report_items.json",
            evidence_guide=EVIDENCE_GUIDE, assays=[], lab_paths=[], report_items_schema=schema,
        )

    guide = render("")
    for source in (
        "gene_dossier('HFE')", "medication_dossier('clopidogrel')", "coverage_at('chr6', 26092913, 26092913)",
        "findings ORDER BY priority_rank LIMIT 50", "domain_assessment_state", "capability_status",
        "blind_loci", "unavailable_sources", "key_positions",
    ):
        assert f"SELECT * FROM {source};" in guide
    for rule in (
        "sole authoritative scientific store", "thin deterministic summary", "query `genome.duckdb`",
        "genome-sync query .", "`status`/`result_summary`", "`caveat`/`trap_warning`", "Never drop `[WARNING: ...]`",
        "claim_status = 'value'", "`status = 'value'` on signed `claims`", "evidence_tier = 'signed_claim'",
        "is_withdrawn = false", "never override refused or withdrawn claims", "not_assessed", "uncovered", "missing",
        "0 rows is NEVER negative", "`assessed_negative` requires complete coverage", "Never pick a winner on `assays_differ`",
        "Assay agreement != clinical confirmation", "need clinical lab confirmation", "coding/splice targets only",
        "Family history keeps its weight", "`labs/<assay>/` is unsigned", "`survey.md` is self-reported",
    ):
        assert rule in guide
    v2_guide = render("", schema=wire.REPORT_ITEMS_V2_SCHEMA)
    assert "status = 'value'" in v2_guide and "key_positions WHERE gene = 'CYP2C19';" in v2_guide
    for forbidden in ("domain_assessment_state", "claim_status", "thin deterministic summary"):
        assert forbidden not in v2_guide
    with pytest.raises(Refused, match="unsupported report_items_schema"):
        render("", schema="report-items/v4")
    for schema, base in ((wire.REPORT_ITEMS_V3_SCHEMA, guide), (wire.REPORT_ITEMS_V2_SCHEMA, v2_guide)):
        remaining = 2048 - len(base.encode())
        prefix = "é" * (remaining // 2) + "a" * (remaining % 2)
        assert len(render(prefix, schema=schema).encode()) == wire.START_HERE_MAX_BYTES == 2048
        with pytest.raises(Refused, match="2048-byte budget"):
            render(prefix + "a", schema=schema)


def _active_guide(**overrides) -> str:
    folder = f"{GENERATIONS_DIR}/g3-abcdef012345"
    guide = wire.render_active_start_here(**{
        "db_rel": f"{folder}/{DB}", "report_name": REPORT, "items_rel": f"{folder}/report_items.json",
        "evidence_guide": EVIDENCE_GUIDE, "assays": ["lr_1", "sr_1"], "lab_paths": [], **overrides,
    })
    assert len(guide.encode()) <= wire.START_HERE_MAX_BYTES == 2048
    return guide


def _hint(guide: str, label: str) -> str:
    (line,) = [line for line in guide.splitlines() if line.startswith(f"- {label}: ")]
    return line.removeprefix(f"- {label}: ")


SR_AND_HIFI = [f"labs/{assay}/reads.cram{end}" for assay in ("lr_1", "sr_1") for end in ("", ".crai")]


@pytest.mark.parametrize("schema", [wire.REPORT_ITEMS_V2_SCHEMA, wire.REPORT_ITEMS_V3_SCHEMA])
def test_active_guide_never_hides_an_assay_or_reads_silently(schema):
    guide = _active_guide(lab_paths=SR_AND_HIFI, report_items_schema=schema)
    assert _hint(guide, "Reads") == "labs/lr_1/reads.cram, labs/sr_1/reads.cram"
    assert _hint(guide, "Assays") == "lr_1, sr_1"
    with_vcfs = [
        *SR_AND_HIFI,
        "labs/lr_1/provider.g.vcf.gz", "labs/lr_1/provider.g.vcf.gz.tbi",
        "labs/sr_1/provider.vcf.gz", "labs/sr_1/provider.vcf.gz.tbi",
    ]
    assert _hint(_active_guide(lab_paths=with_vcfs, report_items_schema=schema), "Reads") == "labs/lr_1/reads.cram, labs/sr_1/reads.cram"

    # Every assay is named before the second file of any assay, and omissions are counted.
    many = [f"labs/lr_1/{n}.bam" for n in range(4)] + ["labs/lr_1/0.bam.bai", "labs/sr_1/reads.cram"]
    guide = _active_guide(lab_paths=many, report_items_schema=schema)
    assert _hint(guide, "Reads") == "labs/lr_1/0.bam, labs/sr_1/reads.cram, labs/lr_1/1.bam, labs/lr_1/2.bam (+1 more in labs/)"
    # When long names do not fit, the count still covers every read file.
    long = [f"labs/a{n}/{'x' * 70}.bam" for n in range(4)]
    assert _hint(_active_guide(lab_paths=long), "Reads") == f"{long[0]}, {long[1]} (+2 more in labs/)"
    huge = [f"labs/a{n}/{'x' * 500}.bam" for n in range(4)]
    assert _hint(_active_guide(lab_paths=huge, report_items_schema=schema), "Reads") == "4 in labs/"
    # A folder that holds only indexes still lists them.
    assert _hint(_active_guide(lab_paths=[SR_AND_HIFI[1]]), "Reads") == SR_AND_HIFI[1]

    assays = [f"a{n}" for n in range(6)]
    assert _hint(_active_guide(assays=assays, report_items_schema=schema), "Assays") == "a0, a1, a2, a3 (+2 more)"
    assert _hint(_active_guide(assays=assays[:4], report_items_schema=schema), "Assays") == "a0, a1, a2, a3"


def test_active_guide_names_the_generation_a_withdrawal_applies_to():
    recall = {"notice_id": "a", "severity": "withdrawn", "target_generation": 2, "text": "Do not use this report"}
    assert "- [withdrawn gen 2] Do not use this report\n" in _active_guide(lab_paths=SR_AND_HIFI, notices=[recall])
    unscoped = [
        {"notice_id": "a", "severity": "info", "text": "plain"},
        {"notice_id": "b", "severity": "warning", "target_generation": None, "text": "null target"},
    ]
    guide = _active_guide(notices=unscoped)
    assert "- [info] plain\n" in guide and "- [warning] null target\n" in guide

    shortened = _active_guide(notices=[{**recall, "text": "y" * 400}])
    assert f"- [withdrawn gen 2] {'y' * 117}...\n" in shortened
    # Every fallback that still shows a notice also shows its generation.
    for text in ("y" * 400, "é" * 400, "🧬" * 400):
        for count in range(1, 6):
            guide = _active_guide(lab_paths=SR_AND_HIFI, notices=[{**recall, "text": text}] * count)
            shown = [line for line in guide.splitlines() if line.startswith("- [withdrawn")]
            assert all(line.startswith("- [withdrawn gen 2] ") for line in shown)
            assert len(shown) == count or f"- (+{count - len(shown)} more in `.genome-sync/CURRENT.json`)" in guide


@pytest.mark.parametrize("target", [2, 10, 1234])
def test_active_guide_keeps_two_long_notices_within_budget(target):
    notices = [
        {"notice_id": str(n), "severity": "withdrawn", "target_generation": target, "text": f"{n}" + "z" * 94} for n in range(2)
    ]
    guide = _active_guide(lab_paths=SR_AND_HIFI, notices=notices)
    assert "SELECT * FROM capability_status;" in guide
    assert _hint(guide, "Assays") == "lr_1, sr_1"
    assert _hint(guide, "Reads") == "2 in labs/"
    for n in range(2):
        assert f"- [withdrawn gen {target}] {n}zzz" in guide

    # Only sidecars left after moving alignments off disk must never render a count-only Reads line.
    sidecars = ["labs/sr_1/reads.cram.crai", "labs/sr_1/reference.txt"]
    sidecar_guide = _active_guide(lab_paths=sidecars, notices=notices)
    assert "- Reads: 2 in labs/" not in sidecar_guide
    assert not any(line.startswith("- Reads:") for line in sidecar_guide.splitlines())
    assert _hint(sidecar_guide, "Assays") == "lr_1, sr_1"

    # Non-alignment lab files (e.g. provider VCFs) render as Lab files, never Reads, when shortened.
    vcfs = ["labs/sr_1/provider.vcf.gz", "labs/lr_1/provider.g.vcf.gz"]
    vcf_guide = _active_guide(lab_paths=vcfs, notices=notices)
    assert "- Reads:" not in vcf_guide
    assert _hint(vcf_guide, "Lab files") == "2 in labs/"


def test_changes_must_match_the_installed_release_and_are_shown_once(client, remote, tmp_path, capsys):
    root = client.destination
    _run_sync(client)
    summary.present(root, client.donor, pubkeys=TEST_PUBKEYS)
    assert "Report:" in capsys.readouterr().out
    installed = _installed(client)
    wrong = publish_generation(tmp_path / "wrong", generation=2, changes_from=(*installed[:2], "0" * 64), compress_db=False)
    with pytest.raises(Refused, match="changes.json interval mismatch"):
        _activate(root, wrong)
    assert _installed(client) == installed

    publish_generation(remote, generation=2, changes_from=installed)
    _run_sync(client, "--only", "results")
    for shown in (True, False):
        summary.present(root, client.donor, pubkeys=TEST_PUBKEYS)
        assert ("CHANGES.md" in capsys.readouterr().out) is shown

    # A new notice about the same results is not a change.
    raw = sign_current(control_seq=3, active=(2, _state(client)["active_manifest_sha256"]),
                       notices=[{"notice_id": "n", "severity": "info", "text": "note"}])
    store.accept_control(root, raw, pubkeys=TEST_PUBKEYS)
    summary.present(root, client.donor, pubkeys=TEST_PUBKEYS)
    assert "No complete comparison" not in capsys.readouterr().out
    (store.state_dir(root) / summary.INTERACTIVE_CURSOR).write_bytes(b"{}")
    with pytest.raises(Refused, match="corrupt interactive summary cursor"):
        summary.present(root, client.donor, pubkeys=TEST_PUBKEYS)


@pytest.mark.parametrize("skip", [False, True], ids=["consecutive", "skipped"])
def test_interactive_cursor_resumes_comparisons_after_each_visit(client, remote, capsys, skip):
    root = client.destination
    cursor = store.state_dir(root) / summary.INTERACTIVE_CURSOR

    def visit(remember=True):
        summary.present(root, client.donor, pubkeys=TEST_PUBKEYS, remember=remember)
        return capsys.readouterr().out

    _run_sync(client, "--only", "results")
    visit(False)
    assert not cursor.exists()
    visit()
    first = storage.load(cursor)
    assert first == dict(zip(("generation", "plan_sha256", "db_sha256"), _installed(client), strict=True))
    previous = (2, "2" * 64, "b" * 64) if skip else _installed(client)
    middle = 3 if skip else 2
    publish_generation(remote, generation=middle, changes_from=previous)
    _run_sync(client, "--only", "results")
    preview = visit(False)
    assert storage.load(cursor) == first
    assert visit() == preview
    assert ("No complete comparison" in preview) is skip
    assert ("Changes:" in preview) is not skip
    saved = storage.load(cursor)
    assert saved["generation"] == middle
    gaps = saved.pop("unresolved_gaps", [])
    assert gaps == ([{"from": first, "to": saved}] if skip else [])
    assert "changed since" not in visit()

    publish_generation(remote, generation=middle + 1, changes_from=_installed(client))
    _run_sync(client, "--only", "results")
    shown = visit()
    assert "Changes:" in shown and "CHANGES.md" in shown and "No complete comparison" not in shown
    assert storage.load(cursor)["generation"] == middle + 1
    assert storage.load(cursor).get("unresolved_gaps", []) == gaps


def test_bad_cursor_or_mismatched_comparison_never_advances(client, remote):
    root = client.destination
    _run_sync(client, "--only", "results")
    summary.present(root, client.donor, pubkeys=TEST_PUBKEYS)
    cursor = store.state_dir(root) / summary.INTERACTIVE_CURSOR
    first = storage.load(cursor)
    publish_generation(remote, generation=2, changes_from=_installed(client))
    _run_sync(client, "--only", "results")
    for invalid in ({"generation": True}, {"db_sha256": "bad"}, {"unresolved_gaps": [{"from": first}]}):
        raw = encode({**first, **invalid})
        cursor.write_bytes(raw)
        with pytest.raises(Refused):
            summary.present(root, client.donor, pubkeys=TEST_PUBKEYS)
        assert cursor.read_bytes() == raw
    raw = encode({**first, "plan_sha256": "0" * 64})
    cursor.write_bytes(raw)
    with pytest.raises(Refused, match="changes.json interval mismatch"):
        summary.present(root, client.donor, pubkeys=TEST_PUBKEYS)
    assert cursor.read_bytes() == raw


@pytest.mark.parametrize("by_notice", [False, True])
def test_a_replacement_may_be_compared_with_the_release_before_the_withdrawn_one(client, remote, capsys, by_notice):
    _run_sync(client, "--only", "results")
    first = _installed(client)
    publish_generation(remote, generation=2)
    _run_sync(client, "--only", "results")
    summary.present(client.destination, client.donor, pubkeys=TEST_PUBKEYS)
    recall = {"notice_id": "n", "severity": "withdrawn", "target_generation": 2, "text": "recalled"}
    withdrawal: dict[str, Any] = (
        {"minimum_generation": 1, "withdrawn_generations": [], "notices": [recall]}
        if by_notice
        else {"minimum_generation": 3, "withdrawn_generations": [withdrawn(2, _state(client)["active_manifest_sha256"])]}
    )
    publish_withdrawal(remote, control_seq=3, **withdrawal)
    _run_sync(client, "--only", "results")
    assert _state(client)["status"] == "WITHDRAWN"
    publish_generation(remote, generation=3, control_seq=4, changes_from=first, **withdrawal)
    _run_sync(client, "--only", "results")
    assert _state(client)["active_generation"] == 3
    capsys.readouterr()
    summary.present(client.destination, client.donor, pubkeys=TEST_PUBKEYS)
    assert "No complete comparison" in capsys.readouterr().out
    cursor = storage.load(store.state_dir(client.destination) / summary.INTERACTIVE_CURSOR)
    assert cursor["generation"] == 3
    assert cursor["unresolved_gaps"][0]["from"]["generation"] == 2


# --- original reads


def test_results_sync_hides_stale_reads_but_lab_sync_can_still_retire_them(client, remote):
    root = client.destination
    retired, added = "labs/sr_1/old.bam", "labs/sr_1/new.bam"
    old = client.payloads[CRAM]
    publish_generation(remote, labs={
        CRAM: ("sr_1", old, client.payloads[CRAI]), retired: ("sr_1", b"RETIRED", None),
    })
    _run_sync(client)
    owned = _state(client)["owned_labs"]
    new = b"X" * len(old)
    release = publish_generation(remote, generation=2, labs={
        CRAM: ("sr_1", new, client.payloads[CRAI]), added: ("sr_1", b"ADDED", None),
    })
    _run_sync(client, "--only", "results")

    def check_guide():
        guide = (root / GUIDE).read_text(encoding="utf-8")
        assert [line for line in guide.splitlines() if line.startswith("- Reads:")] == [f"- Reads: {CRAI}"]
        assert len(guide.encode()) <= wire.START_HERE_MAX_BYTES

    check_guide()
    store.accept_control(root, release["raw_current"], pubkeys=TEST_PUBKEYS)
    check_guide()
    (root / REPORT).unlink()
    verified = store.verify_local(root, pubkeys=TEST_PUBKEYS)
    check_guide()
    assert verified["current_labs"] == [CRAI]
    assert verified["stale_labs"] == sorted([CRAM, retired])
    assert verified["missing_labs"] == sorted([CRAM, added])
    assert _state(client)["owned_labs"] == owned and not _state(client)["retained_labs"]
    assert (root / CRAM).read_bytes() == old and (root / retired).read_bytes() == b"RETIRED"

    _run_sync(client, "--only", "lab")
    assert (root / CRAM).read_bytes() == new and (root / added).read_bytes() == b"ADDED"
    assert (root / RETAINED_DIR / CRAM).read_bytes() == old
    assert (root / RETAINED_DIR / retired).read_bytes() == b"RETIRED"
    verified = store.verify_local(root, pubkeys=TEST_PUBKEYS)
    assert verified["current_labs"] == sorted([CRAM, CRAI, added])
    assert verified["stale_labs"] == verified["missing_labs"] == []


def test_respelled_lab_recognized_and_hashed_on_case_insensitive_volume(client, remote):
    root = client.destination
    _run_sync(client)
    respelled = CRAM.replace("reads.cram", "Reads.cram")
    if not ((root / respelled).exists() and os.path.samestat(os.lstat(root / CRAM), os.lstat(root / respelled))):
        pytest.skip("requires case-insensitive filesystem")
    publish_generation(remote, generation=2, labs={respelled: ("sr_1", client.payloads[CRAM], client.payloads[CRAI])})
    _run_sync(client, "--only", "results")
    assert respelled in (root / GUIDE).read_text(encoding="utf-8")
    verified = store.verify_local(root, pubkeys=TEST_PUBKEYS)
    assert verified["current_labs"] == sorted([respelled, respelled + ".crai"]) or respelled in verified["current_labs"]
    assert CRAM not in verified["stale_labs"] and respelled not in verified["missing_labs"]
    (root / respelled).write_bytes(b"Z" * len(client.payloads[CRAM]))
    with pytest.raises(Refused):
        store.verify_local(root, pubkeys=TEST_PUBKEYS)


def test_lab_first_upgrade_survives_cancelled_results_control_refresh(client, remote):
    root = client.destination
    _run_sync(client)
    new_bytes = b"N" * len(client.payloads[CRAM])
    new_rel = "labs/sr_1/gen2.cram"
    release = publish_generation(remote, generation=2, labs={new_rel: ("sr_1", new_bytes, None)})
    _run_sync(client, "--only", "lab")
    assert new_rel in (root / GUIDE).read_text(encoding="utf-8")
    store.accept_control(root, release["raw_current"], pubkeys=TEST_PUBKEYS)
    assert new_rel in (root / GUIDE).read_text(encoding="utf-8")

    # Opus R1 #1: verify_local hashes the installed gen 2 reads against state.labs_manifest_sha256.
    verified = store.verify_local(root, pubkeys=TEST_PUBKEYS)
    assert verified["current_labs"] == [new_rel]
    assert verified["stale_labs"] == [] and verified["missing_labs"] == []

    # Opus R1 #3: root repair preserves pending lab-first reads in START_HERE.md.
    (root / REPORT).unlink()
    store.check_currency(root, pubkeys=TEST_PUBKEYS)
    assert new_rel in (root / GUIDE).read_text(encoding="utf-8")

    # Opus R1 #1 negative control: damaged gen 2 reads fail local verify.
    (root / new_rel).write_bytes(b"X" * len(new_bytes))
    with pytest.raises(Refused, match="gen2.cram"):
        store.verify_local(root, pubkeys=TEST_PUBKEYS)

    # Opus R1 #2: strict_open SQL queries verify results+DB without failing on moved/damaged lab files.
    result = query.run_query(root, "SELECT 1 AS n", pubkeys=TEST_PUBKEYS, strict_open=True)
    assert result.rows == [{"n": 1}]
    (root / new_rel).unlink()
    result2 = query.run_query(root, "SELECT 1 AS n", pubkeys=TEST_PUBKEYS, strict_open=True)
    assert result2.rows == [{"n": 1}]


def test_verify_distinguishes_optional_reads_from_missing_or_corrupt_installed_files(client):
    root = client.destination
    _run_sync(client, "--only", "results")
    verified = store.verify_local(root, pubkeys=TEST_PUBKEYS)
    assert verified["current_labs"] == verified["stale_labs"] == []
    assert verified["missing_labs"] == [CRAM, CRAI]
    _run_sync(client, "--only", "lab")
    for rel, damage in ((CRAM, b"X" * len(client.payloads[CRAM])), (CRAI, b"short"), (CRAI, None)):
        path = root / rel
        if damage is None:
            path.unlink()
            _run_sync(client, "--only", "results")
            assert rel not in (root / GUIDE).read_text(encoding="utf-8")
        else:
            path.write_bytes(damage)
        with pytest.raises(Refused, match=path.name):
            store.verify_local(root, pubkeys=TEST_PUBKEYS)
        path.write_bytes(client.payloads[rel])


def test_replaced_and_retired_reads_are_kept_until_prune(client, remote):
    root = client.destination
    _run_sync(client)
    live, kept = root / CRAM, root / RETAINED_DIR / CRAM
    for damage in (b"DAMAGED-1", b"DAMAGED-2"):  # The second copy does not overwrite the first.
        live.write_bytes(damage)
        _run_sync(client, "--only", "lab")
        assert live.read_bytes() == client.payloads[CRAM]
    retained = _state(client)["retained_labs"]
    assert {(root / rel).read_bytes() for rel in retained} == {b"DAMAGED-1", b"DAMAGED-2"}
    assert kept.read_bytes() == b"DAMAGED-1" and all(record["damaged"] for record in retained.values())
    _run_sync(client, "--only", "results", "--prune")  # concerns original reads only
    assert _state(client)["retained_labs"] == retained

    publish_generation(remote, generation=2, labs={})
    _run_sync(client)
    state = _state(client)
    assert not (root / "labs").exists() and state["owned_labs"] == {} and len(state["retained_labs"]) == 4
    assert client.payloads[CRAM] in [(root / rel).read_bytes() for rel in state["retained_labs"]]
    assert run_cli(client, "local", "gc", "--prune", str(root)).returncode == 0
    assert not (root / RETAINED_DIR).exists() and _state(client)["retained_labs"] == {}


def test_staged_reads_are_resumed_and_need_no_more_space(client, remote, monkeypatch, tmp_path):
    root, log, reads = client.destination, tmp_path / "downloads.log", b"C" * (8 << 20)
    labs = {CRAM: ("sr_1", reads, b"INDEX")}
    publish_generation(remote, labs=labs)
    _run_sync(client, "--jobs", "1", env={"FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "reads.cram.crai"}, ok=False)
    assert not (root / CRAM).exists() and list(sync.staged_labs(root).iterdir())

    free = [2 << 20]  # enough for the index, too little for another copy of the reads
    monkeypatch.setattr(sync, "free_bytes", lambda _: free[0])
    _run_sync(client, "--only", "lab", env={"FAKE_B2_DOWNLOAD_LOG": str(log)})
    assert (root / CRAM).read_bytes() == reads and not sync.staged_labs(root).exists()
    assert not any(name.endswith("reads.cram") for name in log.read_text().splitlines())

    # Bringing retired reads back copies them from _retained/, which does need space.
    free[0] = 1 << 30
    publish_generation(remote, generation=2, labs={})
    _run_sync(client)
    publish_generation(remote, generation=3, labs=labs)
    free[0] = 2 << 20
    assert "Not enough free disk space" in _run_sync(client, "--only", "lab", ok=False).stderr
    free[0] = 20 << 20
    _run_sync(client, "--only", "lab")
    assert (root / CRAM).read_bytes() == reads


class Killed(BaseException):
    """Ends the process at once, as a power failure does."""


@pytest.mark.parametrize("prune", [False, True])
def test_reads_survive_a_crash_at_any_step_of_their_replacement(client, remote, tmp_path, monkeypatch, prune):
    """Two files are replaced, one is new and one is retired. Then the same or the next release finishes the work."""
    root, state_home = client.destination, Path(client.environment["XDG_STATE_HOME"])
    old = {CRAM: b"OLD-READS", CRAI: b"OLD-INDEX", "labs/sr_1/gone.bam": b"RETIRED"}
    new = {CRAM: b"NEW-READS", CRAI: b"NEW-INDEX", "labs/sr_1/more.bam": b"ADDED"}
    last = {CRAM: b"LAST-READS", CRAI: b"LAST-INDEX", "labs/sr_1/more.bam": b"LAST-ADDED"}
    options = ("--only", "lab", *(("--prune",) if prune else ()))

    def publish(generation: int, files: dict[str, bytes]) -> None:
        reads = {rel: raw for rel, raw in files.items() if rel != CRAI}
        publish_generation(remote, generation=generation, labs={
            rel: ("sr_1", raw, files[CRAI] if rel == CRAM else None) for rel, raw in reads.items()})

    publish(1, old)
    _run_sync(client)
    before = tmp_path / "before"
    for live in (root, state_home):
        shutil.copytree(live, before / live.name)

    def install_until(crash_at: int) -> int:
        """Sync generation 2 and crash before step `crash_at` of the installation. Return the number of steps."""
        steps, install = 0, store.install_labs

        def crashing(function):
            def step(*args, **kwargs):
                nonlocal steps
                steps += 1
                if steps == crash_at:
                    raise Killed
                return function(*args, **kwargs)
            return step

        with monkeypatch.context() as patch:
            def installing(*args, **kwargs):
                for name in ("put", "rename", "remove"):
                    patch.setattr(store, name, crashing(getattr(store, name)))
                install(*args, **kwargs)

            patch.setattr(store, "install_labs", installing)
            _run_sync(client, *options)
        return steps

    publish(2, new)
    steps = install_until(0)
    assert steps == 9  # two commits, three files that leave, three that arrive and the guide
    for crash_at in range(1, steps + 1):
        for generation, files in ((2, new), (3, last)):
            for live in (root, state_home):
                storage.remove_tree(live)
                shutil.copytree(before / live.name, live)
            publish(2, new)
            with pytest.raises(Killed):
                install_until(crash_at)
            publish(generation, files)
            _run_sync(client, *options)
            case = (crash_at, generation)
            found = {path.relative_to(root).as_posix(): path.read_bytes() for path in (root / "labs").rglob("*") if path.is_file()}
            assert found == files and set(_state(client)["owned_labs"]) == set(files), case
            kept = {(root / rel).read_bytes() for rel in _state(client)["retained_labs"] if (root / rel).exists()}
            if prune:
                assert not kept and not (root / RETAINED_DIR).exists(), case
            else:
                assert kept >= set(old.values()), case
            # Each kept file is one that a release delivered, whatever step the crash came before.
            assert not any(record["damaged"] for record in _state(client)["retained_labs"].values()), case
            guide = (root / GUIDE).read_text(encoding="utf-8")
            assert CRAM in guide and "gone.bam" not in guide, case
            assert not sync.staged_labs(root).exists()


def test_the_guide_names_only_reads_that_are_there(client, remote):
    """A full sync writes the guide before it installs the reads, so the installation has to write it again."""
    root = client.destination
    _run_sync(client)
    assert CRAM in (root / GUIDE).read_text(encoding="utf-8")
    renamed = "labs/sr_1/renamed.cram"
    for generation, options, labs in (
        (2, (), {renamed: ("sr_1", b"NEW-READS", b"NEW-INDEX")}),
        (3, ("--only", "lab"), {CRAM: ("sr_1", b"READS-3", b"INDEX-3")}),
        (4, ("--prune",), {}),
    ):
        publish_generation(remote, generation=generation, labs=labs)
        _run_sync(client, *options)
        guide = (root / GUIDE).read_text(encoding="utf-8")
        for rel in (CRAM, renamed):
            assert (rel in guide) is (rel in labs) is (root / rel).exists(), (generation, rel)


def another_disk(*_args, **_kwargs):
    raise OSError(errno.EXDEV, "Cross-device link")


@pytest.mark.skipif(os.name == "nt", reason="needs symlinks and POSIX modes")
@pytest.mark.parametrize("hard_links", [True, False])
def test_kept_reads_never_follow_a_link_to_reads_that_a_later_release_replaces(client, remote, monkeypatch, hard_links):
    root, moved = client.destination, "labs/sr_1/moved.cram"
    reads = client.payloads[CRAM]
    _run_sync(client)
    (root / CRAM).rename(root / moved)
    (root / CRAM).symlink_to("moved.cram")
    if not hard_links:
        monkeypatch.setattr(os, "link", another_disk)
    for generation, raw in ((2, reads), (3, b"READS-3"), (4, b"READS-4")):  # The second one names the donor's file.
        publish_generation(remote, generation=generation, labs={moved: ("sr_1", raw, None)})
        _run_sync(client, "--only", "lab")
        assert (root / moved).read_bytes() == raw and not storage.exists(root / CRAM)
        retained = _state(client)["retained_labs"]
        assert (root / RETAINED_DIR / CRAM).read_bytes() == reads
        for rel, record in retained.items():
            assert storage.matches(root / rel, record["observed_sha256"], record["bytes"]), (generation, rel)


@pytest.mark.skipif(os.name == "nt", reason="needs symlinks")
def test_a_link_to_reads_that_leave_with_it_keeps_its_bytes(client, remote):
    """`a.bam` sorts first. If it left first, the two links would lead nowhere."""
    root, first, middle = client.destination, "labs/sr_1/a.bam", "labs/sr_1/b.bam"
    publish_generation(remote, labs={first: ("sr_1", b"READS-A", None), middle: ("sr_1", b"READS-B", None),
                                     CRAM: ("sr_1", b"READS-C", None)})
    _run_sync(client)
    for rel, target in ((middle, "a.bam"), (CRAM, "b.bam")):
        (root / rel).unlink()
        (root / rel).symlink_to(target)
    publish_generation(remote, generation=2, labs={})
    _run_sync(client, "--only", "lab")
    assert [(root / RETAINED_DIR / rel).read_bytes() for rel in (first, middle, CRAM)] == [b"READS-A"] * 3
    assert not (root / "labs").exists()


@pytest.mark.parametrize("prune", [False, True])
@pytest.mark.parametrize("changed", [False, True])
@pytest.mark.parametrize("renamed", ["labs/sr_1/Reads.cram", "labs/SR_1/reads.cram", "labs/SR_1/READS.CRAM"])
def test_reads_survive_a_rename_that_only_changes_case(client, remote, renamed, changed, prune):
    """macOS and Windows find the live file under both names, so it once left as retired reads."""
    root, assay = client.destination, renamed.split("/")[1]
    old = client.payloads[CRAM]
    raw = b"NEW-READS" if changed else old
    publish_generation(remote, labs={CRAM: ("sr_1", old, None)})
    _run_sync(client)
    ignores_case = (root / CRAM.upper()).exists()
    publish_generation(remote, generation=2, labs={renamed: (assay, raw, None)},
                       assays=[{"assay_id": assay, "platform": "illumina_sr", "calls_sha256": "3" * 64}])
    for section in ("lab", "all"):  # The first sync completes the work, and the second one finds nothing to do.
        _run_sync(client, "--only", section, *(("--prune",) if prune else ()))
        labs = [path for path in (root / "labs").rglob("*") if path.is_file()]
        assert {path.relative_to(root).as_posix(): path.read_bytes() for path in labs} == {renamed: raw}
        assert set(_state(client)["owned_labs"]) == {renamed} and renamed in (root / GUIDE).read_text(encoding="utf-8")
        kept = [(root / rel).read_bytes() for rel in _state(client)["retained_labs"]]
        assert kept == ([] if prune or (ignores_case and not changed) else [old])


@pytest.mark.parametrize("changed", [False, True])
@pytest.mark.parametrize("commit", [1, 2])
def test_a_rename_that_only_changes_case_survives_a_crash(client, remote, monkeypatch, commit, changed):
    root, renamed = client.destination, "labs/SR_1/READS.CRAM"
    old = client.payloads[CRAM]
    raw = b"NEW-READS" if changed else old
    publish_generation(remote, labs={CRAM: ("sr_1", old, None)})
    _run_sync(client)
    publish_generation(remote, generation=2, labs={renamed: ("SR_1", raw, None)},
                       assays=[{"assay_id": "SR_1", "platform": "illumina_sr", "calls_sha256": "3" * 64}])
    install, save, commits = store.install_labs, store._save_state, []

    def killed(*args):
        commits.append(args)
        if len(commits) == commit:
            raise Killed
        save(*args)

    with monkeypatch.context() as patch:
        def installing(*args, **kwargs):
            patch.setattr(store, "_save_state", killed)
            install(*args, **kwargs)

        patch.setattr(store, "install_labs", installing)
        with pytest.raises(Killed):
            _run_sync(client, "--only", "lab")
    _run_sync(client, "--only", "lab")
    labs = [path for path in (root / "labs").rglob("*") if path.is_file()]
    assert {path.relative_to(root).as_posix(): path.read_bytes() for path in labs} == {renamed: raw}
    assert not any(record["damaged"] for record in _state(client)["retained_labs"].values())
    if changed:
        assert old in [(root / rel).read_bytes() for rel in _state(client)["retained_labs"]]


def test_two_hard_links_that_differ_in_case_are_two_files(tmp_path):
    old, new = "labs/sr_1/reads.cram", "labs/sr_1/Reads.cram"
    storage.put(tmp_path / old, b"READS")
    if (tmp_path / new).exists():
        assert store.respelled_labs(tmp_path, [old], [new]) == {new: old}
    else:
        os.link(tmp_path / old, tmp_path / new)
        assert store.respelled_labs(tmp_path, [old], [new]) == {}


@pytest.mark.skipif(os.name == "nt", reason="needs symlinks and POSIX modes")
@pytest.mark.parametrize("crash", [False, True])
@pytest.mark.parametrize("retired", [False, True])
def test_reads_behind_a_relative_link_stay_readable_when_they_are_kept(client, remote, tmp_path, monkeypatch, retired, crash):
    """The donor moved a large file to another disk. A moved relative link would point nowhere."""
    monkeypatch.setattr(os, "link", another_disk)
    root, disk = client.destination, tmp_path / "disk" / "reads.cram"
    _run_sync(client)
    disk.parent.mkdir()
    shutil.move(root / CRAM, disk)
    disk.chmod(0o640)
    (root / CRAM).symlink_to(os.path.relpath(disk, (root / CRAM).parent))
    publish_generation(remote, generation=2, labs={} if retired else {CRAM: ("sr_1", b"NEW-READS", b"NEW-INDEX")})
    if crash:
        def killed(*_args, **_kwargs):
            raise Killed

        with monkeypatch.context() as patch, pytest.raises(Killed):
            patch.setattr(store, "remove", killed)
            _run_sync(client, "--only", "lab")
        assert (root / CRAM).is_symlink() and (root / RETAINED_DIR / CRAM).is_symlink()
    _run_sync(client, "--only", "lab")

    kept = root / RETAINED_DIR / CRAM
    assert kept.read_bytes() == client.payloads[CRAM] == disk.read_bytes()
    assert disk.stat().st_mode & 0o777 == 0o640  # The donor's own file is left as it is.
    record = _state(client)["retained_labs"][f"{RETAINED_DIR}/{CRAM}"]
    assert not record["damaged"] and record["bytes"] == len(client.payloads[CRAM])
    assert storage.exists(root / CRAM) is not retired
    if not retired:
        assert (root / CRAM).read_bytes() == b"NEW-READS" and not (root / CRAM).is_symlink()
    assert run_cli(client, "local", "gc", "--prune", str(root)).returncode == 0
    assert not storage.exists(kept) and disk.read_bytes() == client.payloads[CRAM]


@pytest.mark.skipif(os.name == "nt", reason="needs POSIX hard links and symlinks")
@pytest.mark.parametrize("how", ["symlink_then_move_back", "hard_link_from_retained", "hashed_slot_hard_link"])
def test_retiring_live_reads_that_share_an_inode_with_their_retained_slot(client, remote, tmp_path, how):
    """POSIX rename(2) is a no-op when live and _retained/ paths are hard links to the same inode."""
    root = client.destination
    reads = client.payloads[CRAM]
    publish_generation(remote, generation=1, labs={CRAM: ("sr_1", reads, None)})
    _run_sync(client)
    live = root / CRAM

    if how == "symlink_then_move_back":
        archive = tmp_path / "archive" / "reads.cram"
        archive.parent.mkdir()
        live.rename(archive)
        live.symlink_to(archive)
        publish_generation(remote, generation=2, labs={})
        _run_sync(client, "--only", "lab")
        kept = root / RETAINED_DIR / CRAM
        live.parent.mkdir(parents=True, exist_ok=True)
        archive.rename(live)
    elif how == "hard_link_from_retained":
        publish_generation(remote, generation=2, labs={})
        _run_sync(client, "--only", "lab")
        kept = root / RETAINED_DIR / CRAM
        live.parent.mkdir(parents=True, exist_ok=True)
        os.link(kept, live)
    else:
        live.write_bytes(b"DAMAGED")
        _run_sync(client, "--only", "lab")
        publish_generation(remote, generation=2, labs={})
        _run_sync(client, "--only", "lab")
        kept = root / f"{RETAINED_DIR}/{CRAM}.{storage.sha(reads)[:8]}"
        live.parent.mkdir(parents=True, exist_ok=True)
        os.link(kept, live)

    assert os.path.samestat(os.lstat(live), os.lstat(kept))

    # Restore/re-adopt the CRAM sharing the retained inode, then retire it again.
    publish_generation(remote, generation=3, labs={CRAM: ("sr_1", reads, None)})
    _run_sync(client, "--only", "lab")
    assert CRAM in _state(client)["owned_labs"] and os.path.samestat(os.lstat(live), os.lstat(kept))

    publish_generation(remote, generation=4, labs={})
    _run_sync(client, "--only", "lab")
    assert not storage.exists(live) and not (root / "labs").exists()
    assert kept.read_bytes() == reads and _state(client)["owned_labs"] == {}

    assert run_cli(client, "local", "gc", "--prune", str(root)).returncode == 0
    assert not storage.exists(live) and not (root / RETAINED_DIR).exists()
    assert _state(client)["retained_labs"] == {}

    # A subsequent replacement sync must succeed instead of refusing an orphaned live CRAM.
    publish_generation(remote, generation=5, labs={CRAM: ("sr_1", b"REPLACEMENT-READS", None)})
    _run_sync(client, "--only", "lab")
    assert live.read_bytes() == b"REPLACEMENT-READS"


@pytest.mark.skipif(os.name == "nt", reason="needs POSIX hard links and symlinks")
def test_rename_handles_hard_links_without_deleting_same_entry_or_symlink_targets(tmp_path):
    """storage.rename unlinks distinct hard links to the same inode, never the sole entry or symlink target."""
    a, b, extra = tmp_path / "a", tmp_path / "b", tmp_path / "extra"
    for folder in (a, b, extra):
        folder.mkdir()

    # 1. Distinct hard links in different directories.
    src, dst = a / "reads.cram", b / "reads.cram"
    src.write_bytes(b"READS-1")
    os.link(src, dst)
    storage.rename(src, dst)
    assert not storage.exists(src) and dst.read_bytes() == b"READS-1"

    # 2. Distinct hard links in the same directory.
    same_src, same_dst = a / "one.cram", a / "two.cram"
    same_src.write_bytes(b"READS-2")
    os.link(same_src, same_dst)
    storage.rename(same_src, same_dst)
    assert not storage.exists(same_src) and same_dst.read_bytes() == b"READS-2"

    # 3. Same path, symlinked parent, and case-only alias (even with st_nlink > 1) must never delete the entry.
    keep = a / "keep.cram"
    keep.write_bytes(b"KEEP")
    os.link(keep, extra / "keep.cram")
    storage.rename(keep, keep)
    assert keep.read_bytes() == b"KEEP"

    link_dir = tmp_path / "a_link"
    link_dir.symlink_to(a)
    storage.rename(keep, link_dir / "keep.cram")
    assert keep.read_bytes() == b"KEEP"

    if (a / "KEEP.CRAM").exists():  # case-insensitive disk (e.g. default macOS APFS)
        storage.rename(keep, a / "KEEP.CRAM")
        assert (a / "KEEP.CRAM").read_bytes() == b"KEEP" and "KEEP.CRAM" in os.listdir(a)

    # 4. Target is a symlink pointing to source: os.replace must replace the symlink with the real file.
    real, sym = a / "real.cram", b / "real.cram"
    real.write_bytes(b"REAL")
    sym.symlink_to(real)
    storage.rename(real, sym)
    assert not storage.exists(real) and not sym.is_symlink() and sym.read_bytes() == b"REAL"


# --- the query


def test_a_database_that_is_repaired_during_the_sql_withholds_the_rows(client, monkeypatch):
    """The repair keeps the generation, the manifest and the size. Only the file itself is another one."""
    root = client.destination
    _run_sync(client, "--only", "results")
    database = store.generation_dir(root, _state(client)["active_prefix"]) / DB
    size = database.stat().st_size
    database.parent.chmod(0o700)
    database.chmod(0o600)
    with duckdb.connect(str(database), config={"disabled_optimizers": wire.FAULTY_DUCKDB_OPTIMIZERS}) as db:
        db.execute("UPDATE _internal_claims SET score = 0.12")
        db.execute("CHECKPOINT")
    assert database.stat().st_size == size
    fetch, seen = query._fetch_rows, []

    def repair_meanwhile(*args):
        seen.extend(fetch(*args))
        _run_sync(client, "--only", "results")
        return seen

    sql = "SELECT score FROM claims"
    with monkeypatch.context() as patch:
        patch.setattr(query, "_fetch_rows", repair_meanwhile)
        with pytest.raises(query.QueryWithheld, match="changed during query"):
            query.run_query(root, sql, pubkeys=TEST_PUBKEYS)
    assert seen == [{"score": 0.12}]
    assert _rows(client, sql) == [{"score": 0.99}]


def test_only_strict_open_and_verify_hash_the_database(client, monkeypatch):
    root = client.destination
    _run_sync(client)
    calls: list[str] = []
    with monkeypatch.context() as patch:
        for module, name in ((store, "check"), (wire, "verify_signed_database")):
            original = getattr(module, name)
            patch.setattr(module, name, lambda *a, _name=name, _call=original, **k: calls.append(_name) or _call(*a, **k))
        assert query.run_query(root, "SELECT 1 AS ok", pubkeys=TEST_PUBKEYS).rows == [{"ok": 1}]
        assert calls == []
        assert query.run_query(root, "SELECT 1 AS ok", pubkeys=TEST_PUBKEYS, strict_open=True).rows == [{"ok": 1}]
        assert "check" in calls and calls.count("verify_signed_database") == 1

    database = store.generation_dir(root, _state(client)["active_prefix"]) / DB
    size = database.stat().st_size
    database.parent.chmod(0o700)
    database.chmod(0o600)
    with duckdb.connect(str(database), config={"disabled_optimizers": wire.FAULTY_DUCKDB_OPTIMIZERS}) as db:
        db.execute("UPDATE _internal_claims SET status = 'refused'")
        db.execute("CHECKPOINT")
    strict = _query(client, "SELECT * FROM clinical_findings", "--strict-open")
    assert strict.returncode == 3 and "QUERY WITHHELD" in strict.stderr
    assert run_cli(client, "local", "verify", str(root)).returncode == 1

    # A default query still notices another size, and a file of the same size that is no database.
    for garbage in (b"TRUNCATED", b"\xff" * size):
        database.write_bytes(garbage)
        held = _query(client, "SELECT 1")
        assert held.returncode == 3 and "QUERY WITHHELD" in held.stderr, held.stderr


def test_the_optimizer_guard_holds_in_the_client_and_outside(client):
    _run_sync(client)
    [row] = _rows(client, "SELECT current_setting('disabled_optimizers') AS opts")
    assert {name.strip() for name in row["opts"].split(",")} >= wire.REQUIRED_DISABLED_OPTIMIZERS
    path = store.generation_dir(client.destination, _state(client)["active_prefix"]) / DB
    with duckdb.connect(str(path), read_only=True) as db, pytest.raises(duckdb.InvalidInputException, match="REFUSED"):
        db.execute("SELECT * FROM clinical_findings").fetchall()


def test_an_sql_error_exits_2_with_the_hints_of_duckdb(client):
    """An agent repairs its SQL from them."""
    _run_sync(client, "--only", "results")
    for sql, hint in (
        ("SELECT missing_col FROM clinical_findings", "missing_col"),
        ("SELECT * FROM clinical_finding", 'Did you mean "clinical_findings"?'),
        ("SELECT CAST('not a number' AS INTEGER)", "Could not convert string 'not a number'"),
        ("SELECT 'nan'::DOUBLE AS bad", "non-finite float"),
        ("SELECT 1; SELECT 2", "exactly one SQL statement"),
        ("CREATE TABLE evil(x INT)", "read-only SELECT"),
        ("   ", "empty SQL"),
    ):
        failed = _query(client, sql)
        assert failed.returncode == 2 and hint in failed.stderr, failed.stderr
        assert "Folder verification is intact; fix your SQL and retry." in failed.stderr and "WITHHELD" not in failed.stderr


def test_values_and_duplicate_column_names(client):
    _run_sync(client, "--only", "results")
    sql = "SELECT 1.25 AS n, DATE '2026-12-29' AS d, TIMESTAMP '2026-12-29 12:30:00' AS ts, '\\xde\\xad'::BLOB AS b"
    assert _rows(client, sql) == [{"n": "1.25", "d": "2026-12-29", "ts": "2026-12-29T12:30:00", "b": "dead"}]
    assert _rows(client, "SELECT 1 AS id, 2 AS id, 3 AS id_2") == [{"id": 1, "id_3": 2, "id_2": 3}]


def test_allow_dir_opens_one_folder_for_reading_only(client, tmp_path):
    _run_sync(client, "--only", "results")
    folder, link, outside = tmp_path / "csv", tmp_path / "link", tmp_path / "outside.csv"
    folder.mkdir()
    link.symlink_to(folder)
    (folder / "labs.csv").write_text("marker,val\nHbA1c,5.2\n")
    outside.write_text("secret\n777\n")
    (folder / "leak.csv").symlink_to(outside)
    assert _query(client, f"SELECT * FROM read_csv('{folder}/labs.csv')").returncode == 2
    for allowed, used in ((folder, folder), (link, link), (link, folder)):  # A symlinked data folder is ordinary.
        rows = _rows(client, f"SELECT * FROM read_csv('{used}/labs.csv')", "--allow-dir", str(allowed))
        assert rows == [{"marker": "HbA1c", "val": 5.2}]
    for path in (outside, f"{folder}/../outside.csv", folder / "leak.csv"):
        blocked = _query(client, f"SELECT * FROM read_csv('{path}')", "--allow-dir", str(folder))
        assert blocked.returncode == 2 and "Permission Error" in blocked.stderr and "777" not in blocked.stderr
    for bad_dir in (str(folder / ".." / folder.name), str(tmp_path / "missing-dir"), str(outside)):
        refused = _query(client, "SELECT 1", "--allow-dir", bad_dir)
        assert refused.returncode == 2 and "--allow-dir" in refused.stderr, refused.stderr
        assert "QUERY WITHHELD" not in refused.stderr and "genome-sync sync" not in refused.stderr
    with pytest.raises(ValueError, match="--allow-dir"):
        query.run_query(client.destination, "SELECT 1", pubkeys=TEST_PUBKEYS, allowed_directories=["../refs"])
    written = _query(client, f"EXPLAIN ANALYZE COPY (SELECT 1) TO '{folder}/new.txt'", "--allow-dir", str(folder))
    assert written.returncode == 2 and not (folder / "new.txt").exists()


def test_max_age_hours(client):
    _run_sync(client, "--only", "results")
    assert _rows(client, "SELECT 1 AS ok", "--max-age-hours", "24") == [{"ok": 1}]
    for checked_at, message in (("2020-01-01T00:00:00Z", "offline snapshot is"), ("2099-01-01T00:00:00Z", "in the future")):
        store.put(store.state_path(client.destination), encode({**_state(client), "checked_at": checked_at}))
        stale = _query(client, "SELECT 1 AS ok", "--max-age-hours", "12")
        assert stale.returncode == 3 and message in stale.stderr


@pytest.mark.parametrize("sql", ["SELECT 1 AS ok", "SELECT broken_column"])
def test_max_age_hours_also_holds_when_the_query_ends(client, monkeypatch, sql):
    _run_sync(client, "--only", "results")
    fetch = query._fetch_rows

    class Later(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.now(tz) + timedelta(hours=2)

    def slow(*args):
        try:
            return fetch(*args)
        finally:
            monkeypatch.setattr(query, "datetime", Later)

    monkeypatch.setattr(query, "_fetch_rows", slow)
    with pytest.raises(query.QueryWithheld, match=r"offline snapshot is 2\.0h old"):
        query.run_query(client.destination, sql, pubkeys=TEST_PUBKEYS, max_age_hours=1)


def test_query_and_verify_work_without_writable_tempdir(client, tmp_path, monkeypatch):
    """Read-only sandboxes with no writable temp dir run queries and verify in memory while keeping all guards."""
    _run_sync(client)
    assert query._BASE_CONFIG["memory_limit"] == "3GB"
    assert query.MAX_TEMP_DIRECTORY_SIZE == "2GB"
    settings_sql = (
        "SELECT "
        "(SELECT claim_id FROM clinical_findings) AS claim_id, "
        "current_setting('temp_directory') AS temp_directory, "
        "current_setting('max_temp_directory_size') AS max_temp_directory_size, "
        "current_setting('disabled_optimizers') AS disabled_optimizers, "
        "current_setting('memory_limit') AS memory_limit, "
        "current_setting('threads') AS threads, "
        "current_setting('enable_external_access') AS enable_external_access, "
        "current_setting('lock_configuration') AS lock_configuration"
    )

    def assert_guards(row: dict[str, Any], *, expect_spill: bool) -> None:
        assert row["claim_id"] == "acmg/sf/BRCA1"
        assert {name.strip() for name in row["disabled_optimizers"].split(",")} >= wire.REQUIRED_DISABLED_OPTIMIZERS
        assert row["memory_limit"] == "2.7 GiB"  # DuckDB 2.0.1 formatting of 3GB
        assert row["threads"] == 2
        assert row["enable_external_access"] is False
        assert row["lock_configuration"] is True
        if expect_spill:
            assert Path(row["temp_directory"]).name.startswith("genome-sync-spill-")
            assert row["max_temp_directory_size"] == "1.8 GiB"  # DuckDB 2.0.1 formatting of 2GB
        else:
            assert row["temp_directory"] == ""
            assert row["max_temp_directory_size"] == "0 bytes"

    # Positive control: writable TMPDIR gets a private 0700 spill folder and cleans it up (without calling chmod).
    writable_tmp = tmp_path / "writable_tmp"
    writable_tmp.mkdir()
    with monkeypatch.context() as patch:
        patch.setenv("TMPDIR", str(writable_tmp))
        patch.setattr(os, "chmod", lambda *_a, **_k: (_ for _ in ()).throw(PermissionError("chmod denied")))
        with query._spill_directory() as spill:
            assert spill is not None and Path(spill).parent.resolve() == writable_tmp.resolve()
            if os.name != "nt":
                assert (Path(spill).stat().st_mode & 0o777) == 0o700
        assert list(writable_tmp.iterdir()) == []
        env_tmp = {"TMPDIR": str(writable_tmp), "TEMP": str(writable_tmp), "TMP": str(writable_tmp)}
        run = run_cli(client, "query", str(client.destination), "--strict-open", stdin=settings_sql, env=env_tmp)
        assert run.returncode == 0, run.stderr
        [baseline] = json.loads(run.stdout)["rows"]
    assert_guards(baseline, expect_spill=True)
    assert Path(baseline["temp_directory"]).parent.resolve() == writable_tmp.resolve()
    assert list(writable_tmp.iterdir()) == []

    # Full tmpfs control: if mkdir succeeds on a full root but writing the probe fails with ENOSPC,
    # the candidate is cleaned up and skipped in favor of the next writable root.
    full_tmp = tmp_path / "full_tmp"
    full_tmp.mkdir()
    real_write = os.write

    def enospc_in_full_tmp(fd: int, data: bytes) -> int:
        raise OSError(errno.ENOSPC, "No space left on device")

    with monkeypatch.context() as patch:
        patch.setattr(query.os, "write", enospc_in_full_tmp)
        assert query._create_spill_dir(str(full_tmp)) is None
        patch.setattr(query.os, "write", real_write)
    assert list(full_tmp.iterdir()) == []

    # Poisoned global `tempfile.tempdir` (e.g. an earlier cwd fallback to the donor folder) is NEVER used,
    # and os.getcwd() is NEVER a spill candidate.
    donor_before = sorted(p.name for p in client.destination.iterdir())
    with monkeypatch.context() as patch:
        patch.setattr(tempfile, "tempdir", str(client.destination))
        patch.setattr(query, "_default_temp_roots", lambda: ())
        patch.chdir(client.destination)
        cleared_env = {"TMPDIR": "", "TEMP": "", "TMP": ""}
        run = run_cli(client, "query", str(client.destination), "--strict-open", stdin=settings_sql, env=cleared_env)
        assert run.returncode == 0, run.stderr
        [row] = json.loads(run.stdout)["rows"]
        assert_guards(row, expect_spill=False)
        assert run_cli(client, "local", "verify", str(client.destination), env=cleared_env).returncode == 0
    assert sorted(p.name for p in client.destination.iterdir()) == donor_before

    # Stale cached `tempfile.tempdir` or unwritable TMPDIR falls through to later writable temp roots (2GB spill kept).
    fallback_tmp = tmp_path / "fallback_tmp"
    fallback_tmp.mkdir()
    missing_tmp = tmp_path / "deleted_job_tmp"
    with monkeypatch.context() as patch:
        patch.setattr(tempfile, "tempdir", str(missing_tmp))
        patch.setattr(query, "_default_temp_roots", lambda: (str(fallback_tmp),))
        stale_env = {"TMPDIR": str(missing_tmp), "TEMP": str(missing_tmp), "TMP": str(missing_tmp)}
        run = run_cli(client, "query", str(client.destination), "--strict-open", stdin=settings_sql, env=stale_env)
        assert run.returncode == 0, run.stderr
        [fell_back] = json.loads(run.stdout)["rows"]
    assert_guards(fell_back, expect_spill=True)
    assert Path(fell_back["temp_directory"]).parent.resolve() == fallback_tmp.resolve()
    assert list(fallback_tmp.iterdir()) == []

    # Bounded Windows ACL retry control: denied existing parent directory aborts in 1 mkdir syscall (never TMP_MAX),
    # and genuine colliding entries stop after _SPILL_CREATE_ATTEMPTS.
    existing_dir = tmp_path / "acl_denied"
    existing_dir.mkdir()
    attempts: list[Path] = []

    def win_denied(path: Path, _mode: int = 0o700) -> None:
        attempts.append(path)
        raise PermissionError(errno.EACCES, "Access is denied", str(path))

    with monkeypatch.context() as patch:
        patch.setattr(storage, "WINDOWS", True)
        patch.setattr(query.os, "mkdir", win_denied)
        patch.setattr(query.os.path, "lexists", lambda _p: False)
        assert query._create_spill_dir(str(existing_dir)) is None
        assert len(attempts) == 1
        attempts.clear()
        patch.setattr(query.os.path, "lexists", lambda _p: True)
        assert query._create_spill_dir(str(existing_dir)) is None
        assert len(attempts) == query._SPILL_CREATE_ATTEMPTS

    # Cross-platform no-tempdir path (mirrors `codex exec --sandbox read-only` PermissionError/ENOENT on all roots).
    with monkeypatch.context() as patch:
        patch.setattr(query, "_create_spill_dir", lambda _parent: None)
        for extra in ((), ("--strict-open",)):
            [row] = _rows(client, settings_sql, *extra)
            assert_guards(row, expect_spill=False)
        verified = run_cli(client, "local", "verify", str(client.destination))
        assert verified.returncode == 0 and json.loads(verified.stdout)["generation"] == 1

    if os.name == "nt" or os.geteuid() == 0:
        return

    ro_tmp = tmp_path / "ro_tmp"
    ro_tmp.mkdir()
    ro_tmp.chmod(0o555)
    try:
        # Real chmod 0555 temp dir with no writable fallback roots -> clean in-memory mode for query & local verify.
        ro_env = {**client.environment, "TMPDIR": str(ro_tmp), "TEMP": str(ro_tmp), "TMP": str(ro_tmp)}
        with monkeypatch.context() as patch:
            patch.setattr(query, "_default_temp_roots", lambda: ())
            run = run_cli(client, "query", str(client.destination), "--strict-open", stdin=settings_sql, env=ro_env)
            assert run.returncode == 0, run.stderr
            [row] = json.loads(run.stdout)["rows"]
            assert_guards(row, expect_spill=False)
            assert run_cli(client, "local", "verify", str(client.destination), env=ro_env).returncode == 0
        assert list(ro_tmp.iterdir()) == []

        # Subprocess with unwritable TMPDIR on a host whose system temp dir IS writable still succeeds using fallback spill.
        sub = subprocess.run(
            [str(client.command), "query", "--strict-open", str(client.destination)],
            input=settings_sql,
            env=ro_env,
            text=True,
            capture_output=True,
            check=False,
        )
        assert sub.returncode == 0, sub.stderr
        [sub_row] = json.loads(sub.stdout)["rows"]
        has_system_tmp = any(os.access(p, os.W_OK | os.X_OK) for p in ("/tmp", "/var/tmp", "/usr/tmp"))
        assert_guards(sub_row, expect_spill=has_system_tmp)
        if has_system_tmp:
            assert Path(sub_row["temp_directory"]).parent.resolve() != ro_tmp.resolve()
            assert Path(sub_row["temp_directory"]).parent.resolve() != client.destination.resolve()
            assert not Path(sub_row["temp_directory"]).exists()
        assert list(ro_tmp.iterdir()) == []

        # Real OS read-only sandbox (macOS Seatbelt `deny file-write*`, same mechanism as `codex exec --sandbox read-only`).
        if sys.platform == "darwin" and (sandbox := shutil.which("sandbox-exec")):
            profile = "(version 1)(allow default)(deny file-write*)"
            sb_query = subprocess.run(
                [sandbox, "-p", profile, str(client.command), "query", "--strict-open", "."],
                cwd=client.destination,
                input=settings_sql,
                env=ro_env,
                text=True,
                capture_output=True,
                check=False,
            )
            assert sb_query.returncode == 0, sb_query.stderr
            [sb_row] = json.loads(sb_query.stdout)["rows"]
            assert_guards(sb_row, expect_spill=False)
            sb_verify = subprocess.run(
                [sandbox, "-p", profile, str(client.command), "local", "verify", "."],
                cwd=client.destination,
                env=ro_env,
                text=True,
                capture_output=True,
                check=False,
            )
            assert sb_verify.returncode == 0, sb_verify.stderr
            assert json.loads(sb_verify.stdout)["generation"] == 1
    finally:
        ro_tmp.chmod(0o755)


def test_readonly_no_spill_preserves_guards_and_surfaces_oom_as_sql_error(client, tmp_path, monkeypatch):
    """Without temp space, OOM is a clean exit-2 SQL error with zero .tmp leaks, and every safety guard stays locked."""
    _run_sync(client, "--only", "results")
    gen_dir = store.generation_dir(client.destination, _state(client)["active_prefix"])
    database = gen_dir / DB
    spill_sql = "SELECT count(*) AS n FROM (SELECT repeat(md5(CAST(r AS VARCHAR)), 4) AS s, count(*) FROM range(300000) t(r) GROUP BY s)"

    writable_tmp = tmp_path / "spill_parent"
    writable_tmp.mkdir()
    gen_before = sorted(p.name for p in gen_dir.iterdir())

    # Positive control: with writable temp space (even after a stale TMPDIR) and tight memory_limit, the query spills and succeeds.
    with monkeypatch.context() as patch:
        patch.setitem(query._BASE_CONFIG, "memory_limit", "32MB")
        patch.setattr(query, "_default_temp_roots", lambda: (str(writable_tmp),))
        stale_env = {"TMPDIR": str(tmp_path / "missing_tmp"), "TEMP": "", "TMP": ""}
        run = run_cli(client, "query", str(client.destination), stdin=spill_sql, env=stale_env)
        assert run.returncode == 0, run.stderr
        assert json.loads(run.stdout)["rows"] == [{"n": 300000}]
    assert list(writable_tmp.iterdir()) == []
    assert sorted(p.name for p in gen_dir.iterdir()) == gen_before

    # Negative control: without writable temp space, even if the generation dir were writable, DuckDB never creates
    # `<db>.tmp` next to genome.duckdb and surfaces OutOfMemoryException as exit 2 (SQLQueryError), not exit 3 (withheld).
    gen_dir.chmod(0o700)
    try:
        with monkeypatch.context() as patch:
            patch.setitem(query._BASE_CONFIG, "memory_limit", "32MB")
            patch.setattr(query, "_create_spill_dir", lambda _parent: None)
            oom = _query(client, spill_sql)
        assert oom.returncode == 2, oom.stderr
        assert "OutOfMemoryException" in oom.stderr
        assert "Folder verification is intact; fix your SQL and retry." in oom.stderr
        assert "WITHHELD" not in oom.stderr
        assert sorted(p.name for p in gen_dir.iterdir()) == gen_before
    finally:
        gen_dir.chmod(0o555)

    # Security and error-propagation controls without writable temp space.
    allowed_dir = tmp_path / "allowed"
    allowed_dir.mkdir()
    (allowed_dir / "ok.csv").write_text("k\n1\n")
    outside_csv = tmp_path / "secret.csv"
    outside_csv.write_text("k\n9\n")

    with monkeypatch.context() as patch:
        patch.setattr(query, "_create_spill_dir", lambda _parent: None)

        # Locked configuration cannot be unlocked or redirected to a temp dir.
        with query._connect_readonly(database) as db:
            with pytest.raises(duckdb.InvalidInputException):
                db.execute(f"SET temp_directory = '{writable_tmp}'")
            with pytest.raises(duckdb.InvalidInputException):
                db.execute("SET disabled_optimizers = ''")

        # External access remains blocked unless explicitly allowed via --allow-dir.
        assert _query(client, f"SELECT * FROM read_csv('{allowed_dir}/ok.csv')").returncode == 2
        assert _rows(client, f"SELECT * FROM read_csv('{allowed_dir}/ok.csv')", "--allow-dir", str(allowed_dir)) == [{"k": 1}]
        blocked = _query(client, f"SELECT * FROM read_csv('{outside_csv}')", "--allow-dir", str(allowed_dir))
        assert blocked.returncode == 2 and "Permission Error" in blocked.stderr

        # DB open / body OSError and IOException are never swallowed by _spill_directory().
        with pytest.raises(duckdb.IOException), query._connect_readonly(tmp_path / "missing.duckdb"):
            pass
        with pytest.raises(OSError, match="body boom"), query._connect_readonly(database):
            raise OSError("body boom")

        # Tampered DB still fails --strict-open with exit 3 (QUERY WITHHELD).
        gen_dir.chmod(0o700)
        database.chmod(0o600)
        try:
            with duckdb.connect(str(database), config={"disabled_optimizers": wire.FAULTY_DUCKDB_OPTIMIZERS}) as db:
                db.execute("UPDATE _internal_claims SET status = 'refused'")
                db.execute("CHECKPOINT")
            tampered = _query(client, "SELECT * FROM clinical_findings", "--strict-open")
            assert tampered.returncode == 3 and "QUERY WITHHELD" in tampered.stderr
        finally:
            database.chmod(0o444)
            gen_dir.chmod(0o555)
