"""15-scenario end-to-end suite covering delivery-wire-v1 sync, store, external floor, and stateless query."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path

import duckdb
import pytest
from conftest import (
    SETUP_KEYS,
    TEST_ACTIVE_KEY_ID,
    TEST_ACTIVE_SEED,
    TEST_BACKUP_KEY_ID,
    TEST_BACKUP_SEED,
    TEST_PUBKEYS,
    FakeGenomeSync,
    build_changes_doc,
    publish_generation,
    publish_withdrawal,
)

from genome_sync import hifi_lab, query, store, summary, transaction, wire
from genome_sync.storage import (
    DB,
    EVIDENCE_GUIDE,
    GENERATIONS_DIR,
    GUIDE,
    REPORT,
    RETAINED_DIR,
    TEMP_MARKER,
    TEMP_MARKER_BYTES,
    Refused,
    encode,
    sha,
)


def _run_sync(
    client: FakeGenomeSync,
    *args: str,
    env_extra: dict[str, str] | None = None,
    expect_ok: bool = True,
) -> subprocess.CompletedProcess[str]:
    env = {**client.environment, **SETUP_KEYS, **(env_extra or {})}
    cmd = [str(client.command), "--yes", "-d", str(client.destination), *args, client.donor]
    proc = subprocess.run(cmd, env=env, text=True, capture_output=True, check=False)
    if expect_ok:
        assert proc.returncode == 0, f"STDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
    else:
        assert proc.returncode != 0, f"Expected failure, got 0:\n{proc.stdout}\n{proc.stderr}"
    return proc


def _run_query_cli(
    client: FakeGenomeSync,
    sql: str,
    *extra_args: str,
    env_extra: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    env = {**client.environment, **(env_extra or {})}
    cmd = [str(client.command), "query", str(client.destination), *extra_args]
    return subprocess.run(cmd, input=sql, env=env, text=True, capture_output=True, check=False)


# ---------------------------------------------------------------------------
# Scenario 1: Happy-path Gen 1 sync, immutable layout, verify, stateless query
# ---------------------------------------------------------------------------

def test_s01_happy_path_sync_verify_stateless_query(fake_genome_sync: FakeGenomeSync, monkeypatch) -> None:
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])
    root = client.destination
    _run_sync(client)

    # Check clean local directory layout (zero `current` symlink!)
    assert not (root / "current").exists() and not (root / "current").is_symlink()
    assert (root / REPORT).is_file()
    assert (root / EVIDENCE_GUIDE).is_file()
    assert (root / GUIDE).is_file()
    guide_bytes = (root / GUIDE).read_bytes()
    assert len(guide_bytes) <= store.START_HERE_MAX_BYTES
    guide_text = guide_bytes.decode("utf-8")
    assert "[EVIDENCE.md](EVIDENCE.md)" in guide_text
    assert "Precedence:" in guide_text
    assert "SET disabled_optimizers='statistics_propagation,common_subplan';" in guide_text

    state = store.load_local_state(root)
    assert state is not None and state["status"] == "ACTIVE" and state["active_generation"] == 1
    gen_dir = store.generation_dir(root, state["active_prefix"])
    assert (gen_dir.lstat().st_mode & 0o777) == 0o555
    assert ((gen_dir / DB).lstat().st_mode & 0o777) == 0o444

    # External anti-rollback floor created outside synced folder
    floor = store.load_floor(client.donor)
    assert floor is not None and floor["highest_control_seq"] == 1

    # Offline CLI `genome-sync local verify`
    ver = subprocess.run(
        [str(client.command), "local", "verify", str(root)],
        env=client.environment,
        text=True,
        capture_output=True,
        check=True,
    )
    ver_doc = json.loads(ver.stdout)
    assert ver_doc["generation"] == 1 and ver_doc["status"] == "ACTIVE"

    # Stateless `genome-sync query` mutates ZERO files under .genome-sync/
    before_state_files = {
        p.name: p.read_bytes()
        for p in store.state_dir(root).iterdir()
        if p.is_file()
    }
    res = _run_query_cli(client, "SELECT claim_id, status FROM clinical_findings")
    assert res.returncode == 0, res.stderr
    payload = json.loads(res.stdout)
    assert payload["rows"] == [{"claim_id": "acmg/sf/BRCA1", "status": "value"}]
    assert payload["freshness"]["generation"] == 1
    assert payload["freshness"]["control_seq"] == 1
    assert payload["freshness"]["offline"] is True
    after_state_files = {
        p.name: p.read_bytes()
        for p in store.state_dir(root).iterdir()
        if p.is_file()
    }
    assert after_state_files == before_state_files


# ---------------------------------------------------------------------------
# Scenario 2: Tampered remote envelope / wrong key fails closed & preserves local
# ---------------------------------------------------------------------------

def test_s02_tampered_remote_envelope_fails_closed_preserving_local(fake_genome_sync: FakeGenomeSync) -> None:
    client = fake_genome_sync
    _run_sync(client)
    before_report = (client.destination / REPORT).read_bytes()

    # Corrupt signature in remote CURRENT.json
    remote_current = Path(client.environment["FAKE_B2_ROOT"]) / client.donor / "CURRENT.json"
    env = json.loads(remote_current.read_text(encoding="utf-8"))
    env["sig_hex"] = ("f" if env["sig_hex"][0] != "f" else "0") + env["sig_hex"][1:]
    remote_current.write_bytes(encode(env, wire=True))

    _run_sync(client, expect_ok=False)
    assert (client.destination / REPORT).read_bytes() == before_report
    assert store.verify_local(client.destination, pubkeys=TEST_PUBKEYS)["generation"] == 1


# ---------------------------------------------------------------------------
# Scenario 3: control_seq rollback & equal control_seq hard conflict
# ---------------------------------------------------------------------------

def test_s03_control_seq_rollback_and_equal_seq_conflict(fake_genome_sync: FakeGenomeSync, monkeypatch) -> None:
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])
    remote_root = Path(client.environment["FAKE_B2_ROOT"])
    _run_sync(client)

    gen1_current_raw = (remote_root / client.donor / "CURRENT.json").read_bytes()
    # Publish gen 2 at control_seq=2 and sync
    publish_generation(remote_root, donor=client.donor, generation=2, control_seq=2)
    _run_sync(client, "--only", "results")
    assert store.load_local_state(client.destination)["control_seq"] == 2

    # Rollback remote CURRENT.json to control_seq=1 -> REFUSED
    (remote_root / client.donor / "CURRENT.json").write_bytes(gen1_current_raw)
    _run_sync(client, "--only", "results", expect_ok=False)

    # Equal control_seq=2 with different payload bytes -> hard conflict REFUSED
    publish_generation(
        remote_root,
        donor=client.donor,
        generation=2,
        control_seq=2,
        notices=[{"notice_id": "n-diff", "severity": "info", "text": "conflicting bytes"}],
    )
    _run_sync(client, "--only", "results", expect_ok=False)


# ---------------------------------------------------------------------------
# Scenario 4: External anti-rollback floor detects Time Machine folder restore
# ---------------------------------------------------------------------------

def test_s04_external_floor_detects_time_machine_folder_restore(
    fake_genome_sync: FakeGenomeSync, tmp_path: Path, monkeypatch
) -> None:
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])
    remote_root = Path(client.environment["FAKE_B2_ROOT"])
    _run_sync(client)

    # Take a "Time Machine" backup of the Gen 1 folder
    backup = tmp_path / "timemachine-gen1"
    shutil.copytree(client.destination, backup)

    # Advance to Gen 2 (advances external floor to control_seq=2, min_gen=2)
    publish_generation(remote_root, donor=client.donor, generation=2, control_seq=2)
    _run_sync(client, "--only", "results")
    assert store.load_floor(client.donor)["highest_control_seq"] == 2

    # Restore Gen 1 folder from Time Machine backup (overwriting local .genome-sync/!)
    store._remove_readonly_tree(
        store.generation_dir(client.destination, store.load_local_state(client.destination)["active_prefix"])
    )
    shutil.rmtree(client.destination)
    shutil.copytree(backup, client.destination)

    # Both verify_local AND `genome-sync query` MUST refuse (exit 3 QUERY WITHHELD)!
    with pytest.raises(Refused, match="anti-rollback floor"):
        store.verify_local(client.destination, pubkeys=TEST_PUBKEYS)
    res = _run_query_cli(client, "SELECT * FROM clinical_findings")
    assert res.returncode == 3
    assert "QUERY WITHHELD" in res.stderr
    assert "anti-rollback floor" in res.stderr


# ---------------------------------------------------------------------------
# Scenario 5: Generation rebinding & withdrawn generation resurrection refused
# ---------------------------------------------------------------------------

def test_s05_generation_rebinding_and_withdrawal_resurrection_refused(
    fake_genome_sync: FakeGenomeSync, monkeypatch
) -> None:
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])
    remote_root = Path(client.environment["FAKE_B2_ROOT"])
    _run_sync(client)

    gen1_state = store.load_local_state(client.destination)
    gen1_sha = gen1_state["active_manifest_sha256"]

    # Rebind generation 1 to different manifest at higher control_seq=2 -> REFUSED
    publish_generation(
        remote_root,
        donor=client.donor,
        generation=1,
        control_seq=2,
        report_text="Forged Gen 1 report\n",
    )
    _run_sync(client, "--only", "results", expect_ok=False)

    # Withdraw gen 1 at control_seq=2
    publish_withdrawal(
        remote_root,
        donor=client.donor,
        control_seq=2,
        minimum_generation=2,
        withdrawn_generations=[{
            "generation": 1,
            "manifest_sha256": gen1_sha,
            "reason": "recalled",
            "withdrawn_at": "2026-12-29T13:00:00Z",
        }],
    )
    _run_sync(client, "--only", "results")
    assert store.load_local_state(client.destination)["status"] == "WITHDRAWN"

    # Attempt to resurrect gen 1 at control_seq=3 even on a fresh folder -> external floor REFUSES!
    resurrect = wire.sign_envelope(
        {
            "schema_version": wire.CURRENT_SCHEMA,
            "donor_id": client.donor,
            "control_seq": 3,
            "active_generation": 1,
            "active_manifest_sha256": gen1_sha,
            "manifest_prefix": f"g1-{gen1_sha[:12]}",
            "minimum_generation": 1,
            "withdrawn_generations": [],
            "notices": [],
            "published_at": "2026-12-29T14:00:00Z",
        },
        domain=wire.CURRENT_DOMAIN,
        key_id=TEST_ACTIVE_KEY_ID,
        private_key=TEST_ACTIVE_SEED,
    )
    with pytest.raises(Refused, match="anti-rollback floor"):
        store.accept_control(client.destination, resurrect, pubkeys=TEST_PUBKEYS)


# ---------------------------------------------------------------------------
# Scenario 6: Withdrawal unlinks donor_report.txt BEFORE commit + mid-query withdrawal
# ---------------------------------------------------------------------------

def test_s06_withdrawal_unlinks_report_before_commit_and_mid_query_hold(
    fake_genome_sync: FakeGenomeSync, monkeypatch
) -> None:
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])
    remote_root = Path(client.environment["FAKE_B2_ROOT"])
    _run_sync(client)
    gen1_sha = store.load_local_state(client.destination)["active_manifest_sha256"]
    assert (client.destination / REPORT).is_file()

    wd_raw = publish_withdrawal(
        remote_root,
        donor=client.donor,
        control_seq=2,
        minimum_generation=2,
        withdrawn_generations=[{
            "generation": 1,
            "manifest_sha256": gen1_sha,
            "reason": "wrong variant call",
            "withdrawn_at": "2026-12-29T13:05:00Z",
        }],
    )

    # Positive control on ordering: prove donor_report.txt is ALREADY unlinked when state.json is written!
    orig_put = store.put
    report_existed_when_state_written: list[bool] = []

    def spy_put(path: Path, data: bytes, mode: int = 0o600) -> None:
        if path == store.state_path(client.destination):
            report_existed_when_state_written.append((client.destination / REPORT).exists())
        orig_put(path, data, mode=mode)

    monkeypatch.setattr(store, "put", spy_put)
    store.accept_control(client.destination, wd_raw, pubkeys=TEST_PUBKEYS)
    assert report_existed_when_state_written == [False], "donor_report.txt must be unlinked BEFORE state commit!"
    assert not (client.destination / REPORT).exists()
    guide = (client.destination / GUIDE).read_text(encoding="utf-8")
    assert "WITHDRAWN" in guide and "wrong variant call" in guide and "[EVIDENCE.md](EVIDENCE.md)" in guide
    assert len(guide.encode("utf-8")) <= store.START_HERE_MAX_BYTES

    # Query against withdrawn folder exits 3 (QUERY WITHHELD)
    res = _run_query_cli(client, "SELECT * FROM clinical_findings")
    assert res.returncode == 3 and "QUERY WITHHELD" in res.stderr

    # Mid-query withdrawal: pre-SQL sees active gen 2, post-SQL sees withdrawal -> rows DISCARDED!
    gen2 = publish_generation(
        remote_root,
        donor=client.donor,
        generation=2,
        control_seq=3,
        minimum_generation=2,
        withdrawn_generations=[{
            "generation": 1,
            "manifest_sha256": gen1_sha,
            "reason": "wrong variant call",
            "withdrawn_at": "2026-12-29T13:05:00Z",
        }],
    )
    _run_sync(client, "--only", "results")
    wd2_raw = publish_withdrawal(
        remote_root,
        donor=client.donor,
        control_seq=4,
        minimum_generation=3,
        withdrawn_generations=[
            {
                "generation": 1,
                "manifest_sha256": gen1_sha,
                "reason": "wrong variant call",
                "withdrawn_at": "2026-12-29T13:05:00Z",
            },
            {
                "generation": 2,
                "manifest_sha256": gen2["manifest_sha256"],
                "reason": "mid-query recall",
                "withdrawn_at": "2026-12-29T13:10:00Z",
            },
        ],
    )
    calls = {"n": 0}

    def provider() -> bytes:
        calls["n"] += 1
        return gen2["raw_current"] if calls["n"] == 1 else wd2_raw

    with pytest.raises(query.QueryWithheld, match="withdrawn"):
        query.run_query(
            client.destination,
            "SELECT * FROM clinical_findings",
            pubkeys=TEST_PUBKEYS,
            remote_current_provider=provider,
        )
    assert not (client.destination / REPORT).exists()


# ---------------------------------------------------------------------------
# Scenario 7: Replacement gen N+1, 1-gen retention under gc.lock, changes.json
# ---------------------------------------------------------------------------

def test_s07_replacement_gen_single_gen_retention_and_changes_interval(
    fake_genome_sync: FakeGenomeSync, monkeypatch, capsys
) -> None:
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])
    remote_root = Path(client.environment["FAKE_B2_ROOT"])
    _run_sync(client)
    state1 = store.load_local_state(client.destination)
    prefix1 = state1["active_prefix"]

    # Present initial interactive summary
    summary.present(client.destination, client.donor, pubkeys=TEST_PUBKEYS)
    assert "Report:" in capsys.readouterr().out

    # Build Gen 2 DB bytes once so bad_pub and good_pub share identical genome.duckdb SHA-256
    gen2_probe = publish_generation(
        remote_root / "_probe",
        donor=client.donor,
        generation=2,
        control_seq=2,
        claim_rows=[
            ("acmg/sf/BRCA1", "value", False, 0.99, "signed_claim"),
            ("pgx/CYP2C19", "value", False, 0.88, "signed_claim"),
        ],
    )
    prebuilt_gen2 = (
        gen2_probe["db_raw"],
        gen2_probe["manifest"]["manifest_signed_tables"],
        gen2_probe["manifest"]["manifest_signed_views"],
    )
    # Wrong previous_db_sha256 in changes.json MUST be refused at activation (without poisoning gen 2 binding)!
    bad_changes = build_changes_doc(
        donor_id=client.donor,
        prev_gen=1,
        prev_plan_sha=state1["active_plan_sha256"],
        prev_db_sha="0" * 64,
        curr_gen=2,
        curr_plan_sha=gen2_probe["plan_sha256"],
        curr_db_sha=gen2_probe["db_sha256"],
    )
    bad_pub = publish_generation(
        remote_root / "_bad_gen2",
        donor=client.donor,
        generation=2,
        control_seq=2,
        prebuilt_db=prebuilt_gen2,
        changes_bytes=bad_changes,
        changes_md=b"# Changes\n",
        compress_db=False,
    )
    bad_stage = remote_root / "_bad_gen2" / client.donor / bad_pub["manifest_prefix"]
    with pytest.raises(Refused, match="changes.json interval mismatch"):
        store.activate_generation(
            client.destination,
            bad_pub["raw_current"],
            bad_pub["raw_manifest"],
            bad_stage,
            pubkeys=TEST_PUBKEYS,
            expected_donor_id=client.donor,
        )

    # Valid changes.json matching exact Gen 1 -> Gen 2 interval succeeds!
    good_changes = build_changes_doc(
        donor_id=client.donor,
        prev_gen=1,
        prev_plan_sha=state1["active_plan_sha256"],
        prev_db_sha=state1["active_db_sha256"],
        curr_gen=2,
        curr_plan_sha=gen2_probe["plan_sha256"],
        curr_db_sha=gen2_probe["db_sha256"],
    )
    publish_generation(
        remote_root,
        donor=client.donor,
        generation=2,
        control_seq=2,
        prebuilt_db=prebuilt_gen2,
        changes_bytes=good_changes,
        changes_md=b"# Changes Gen 1 -> Gen 2\n",
    )
    _run_sync(client, "--only", "results")

    # Verify ONLY 1 active generation is retained on disk (Gen 1 reclaimed under gc.lock!)
    state2 = store.load_local_state(client.destination)
    assert state2["active_generation"] == 2
    assert state2["owned_generations"] == [state2["active_prefix"]]
    gen_dirs = [p.name for p in (client.destination / GENERATIONS_DIR).iterdir()]
    assert gen_dirs == [state2["active_prefix"]]
    assert prefix1 not in gen_dirs

    # Interactive summary presents CHANGES.md once, then clears diff on second visit
    summary.present(client.destination, client.donor, pubkeys=TEST_PUBKEYS)
    out = capsys.readouterr().out
    assert "CHANGES.md" in out
    summary.present(client.destination, client.donor, pubkeys=TEST_PUBKEYS)
    assert "CHANGES.md" not in capsys.readouterr().out


# ---------------------------------------------------------------------------
# Scenario 8: On-disk DB tampering caught at query open (exit 3)
# ---------------------------------------------------------------------------

def test_s08_on_disk_db_tampering_caught_at_query_open(fake_genome_sync: FakeGenomeSync) -> None:
    client = fake_genome_sync
    _run_sync(client)
    state = store.load_local_state(client.destination)
    gen_dir = store.generation_dir(client.destination, state["active_prefix"])
    db_file = gen_dir / DB

    # Temporarily chmod writable and tamper a row in _internal_claims
    os.chmod(gen_dir, 0o700)
    os.chmod(db_file, 0o600)
    with duckdb.connect(str(db_file), config={"disabled_optimizers": "statistics_propagation,common_subplan"}) as con:
        con.execute("UPDATE _internal_claims SET status = 'refused'")
        con.execute("CHECKPOINT")
    os.chmod(db_file, 0o444)
    os.chmod(gen_dir, 0o555)

    res = _run_query_cli(client, "SELECT * FROM clinical_findings")
    assert res.returncode == 3
    assert "QUERY WITHHELD" in res.stderr


# ---------------------------------------------------------------------------
# Scenario 9: Optimizer guard verified on connection & direct DuckDB 0-row views
# ---------------------------------------------------------------------------

def test_s09_optimizer_guard_enforced_in_query_and_direct_duckdb(fake_genome_sync: FakeGenomeSync) -> None:
    client = fake_genome_sync
    _run_sync(client)
    res = _run_query_cli(client, "SELECT current_setting('disabled_optimizers') AS opts")
    assert res.returncode == 0, res.stderr
    opts = {p.strip() for p in json.loads(res.stdout)["rows"][0]["opts"].split(",")}
    assert wire.REQUIRED_DISABLED_OPTIMIZERS <= opts

    # Direct DuckDB without setting disabled_optimizers is refused by view's _guard CTE
    state = store.load_local_state(client.destination)
    db_file = store.generation_dir(client.destination, state["active_prefix"]) / DB
    with (
        duckdb.connect(str(db_file), read_only=True) as raw_db,
        pytest.raises(duckdb.InvalidInputException, match="REFUSED"),
    ):
        raw_db.execute("SELECT * FROM clinical_findings").fetchall()


# ---------------------------------------------------------------------------
# Scenario 10: CLI exit 2 (SQL error) vs exit 3 (QUERY WITHHELD) + precedence
# ---------------------------------------------------------------------------

def test_s10_cli_sql_error_vs_cryptographic_hold_and_withdrawal_precedence(
    fake_genome_sync: FakeGenomeSync, monkeypatch
) -> None:
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])
    remote_root = Path(client.environment["FAKE_B2_ROOT"])
    _run_sync(client)

    # Syntax / binder / catalog / multi-statement / write SQL -> exit 2, intact message, no path leak!
    for bad_sql in (
        "SELECT missing_col FROM clinical_findings",
        "SELECT * FROM nonexistent_table",
        "SELECT 1; SELECT 2",
        "CREATE TABLE evil(x INT)",
        "   ",
    ):
        res = _run_query_cli(client, bad_sql)
        assert res.returncode == 2, f"{bad_sql}: got {res.returncode}, stderr={res.stderr}"
        assert "Folder verification is intact; fix your SQL and retry." in res.stderr
        assert "QUERY WITHHELD" not in res.stderr
        assert str(client.destination) not in res.stderr

    # Failed SQL DURING a mid-query withdrawal MUST still raise QueryWithheld (NOT SQLQueryError)!
    gen1_current = (remote_root / client.donor / "CURRENT.json").read_bytes()
    gen1_sha = store.load_local_state(client.destination)["active_manifest_sha256"]
    wd_raw = publish_withdrawal(
        remote_root,
        donor=client.donor,
        control_seq=2,
        minimum_generation=2,
        withdrawn_generations=[{
            "generation": 1,
            "manifest_sha256": gen1_sha,
            "reason": "recall during bad SQL",
            "withdrawn_at": "2026-12-29T13:15:00Z",
        }],
    )
    calls = {"n": 0}

    def provider() -> bytes:
        calls["n"] += 1
        return gen1_current if calls["n"] == 1 else wd_raw

    with pytest.raises(query.QueryWithheld, match="withdrawn"):
        query.run_query(
            client.destination,
            "SELECT totally_broken_column FROM clinical_findings",
            pubkeys=TEST_PUBKEYS,
            remote_current_provider=provider,
        )


# ---------------------------------------------------------------------------
# Scenario 11: allowed_directories CSV read & confinement + clean spill dir
# ---------------------------------------------------------------------------

def test_s11_allowed_directories_and_clean_private_spill(
    fake_genome_sync: FakeGenomeSync, tmp_path: Path
) -> None:
    client = fake_genome_sync
    _run_sync(client)

    csv_dir = tmp_path / "donor_csvs"
    csv_dir.mkdir()
    (csv_dir / "labs.csv").write_text("marker,val\nHbA1c,5.2\n", encoding="utf-8")
    outside = tmp_path / "outside.csv"
    outside.write_text("secret,val\nkey,999\n", encoding="utf-8")

    # Without --allow-dir, reading CSV is blocked (exit 2 PermissionException)
    blocked = _run_query_cli(client, f"SELECT * FROM read_csv('{csv_dir / 'labs.csv'}')")
    assert blocked.returncode == 2

    # With --allow-dir, reading allowed CSV works cleanly!
    allowed = _run_query_cli(
        client,
        f"SELECT marker, val FROM read_csv('{csv_dir / 'labs.csv'}')",
        "--allow-dir",
        str(csv_dir),
    )
    assert allowed.returncode == 0, allowed.stderr
    assert json.loads(allowed.stdout)["rows"] == [{"marker": "HbA1c", "val": 5.2}]

    # Outside file & ../ traversal are STILL blocked even with --allow-dir!
    for bad_path in (str(outside), f"{csv_dir}/../outside.csv"):
        esc = _run_query_cli(
            client,
            f"SELECT * FROM read_csv('{bad_path}')",
            "--allow-dir",
            str(csv_dir),
        )
        assert esc.returncode == 2
        assert str(tmp_path) not in esc.stderr

    # Symlink --allow-dir is refused fail-closed!
    sym_dir = tmp_path / "sym_csvs"
    sym_dir.symlink_to(csv_dir)
    sym_res = _run_query_cli(
        client,
        f"SELECT marker, val FROM read_csv('{csv_dir / 'labs.csv'}')",
        "--allow-dir",
        str(sym_dir),
    )
    assert sym_res.returncode == 3 and "QUERY WITHHELD" in sym_res.stderr

    # Zero leftover spill / temp files in donor folder
    assert not list(client.destination.glob("*.tmp*"))


# ---------------------------------------------------------------------------
# Scenario 12: _retained/ preservation & --prune strictly for original lab reads
# ---------------------------------------------------------------------------

def test_s12_retained_lab_preservation_and_prune(fake_genome_sync: FakeGenomeSync) -> None:
    client = fake_genome_sync
    remote_root = Path(client.environment["FAKE_B2_ROOT"])
    _run_sync(client)
    assert (client.destination / "labs/sr_1/reads.cram").is_file()

    # Gen 2 drops original lab file (labs={}) -> default sync preserves it in _retained/
    publish_generation(remote_root, donor=client.donor, generation=2, control_seq=2, labs={})
    _run_sync(client)
    assert not (client.destination / "labs/sr_1/reads.cram").exists()
    retained_cram = client.destination / RETAINED_DIR / "labs/sr_1/reads.cram"
    assert retained_cram.is_file()
    assert retained_cram.read_bytes() == client.payloads["labs/sr_1/reads.cram"]

    # Explicit `genome-sync local gc --prune` deletes `_retained/` lab files
    gc = subprocess.run(
        [str(client.command), "local", "gc", "--prune", str(client.destination)],
        env=client.environment,
        text=True,
        capture_output=True,
        check=True,
    )
    assert gc.returncode == 0
    assert not retained_cram.exists()
    assert store.load_local_state(client.destination)["retained_labs"] == {}


# ---------------------------------------------------------------------------
# Scenario 13: Interrupted download recovery & SIGKILL atomic lab-swap rollback
# ---------------------------------------------------------------------------

def test_s13_partial_download_and_sigkill_lab_rollback_recovery(
    fake_genome_sync: FakeGenomeSync, tmp_path: Path
) -> None:
    client = fake_genome_sync
    remote_root = Path(client.environment["FAKE_B2_ROOT"])
    _run_sync(client)
    gen1_prefix = store.load_local_state(client.destination)["active_prefix"]

    # Inject download failure during Gen 2 -> Gen 1 remains active and intact, staging swept on retry!
    publish_generation(remote_root, donor=client.donor, generation=2, control_seq=2)
    _run_sync(
        client,
        "--only",
        "results",
        env_extra={"FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "genome.duckdb.zst"},
        expect_ok=False,
    )
    # Retry succeeds and sweeps partial staging cleanly
    _run_sync(client, "--only", "results")
    assert store.load_local_state(client.destination)["active_generation"] == 2
    assert not (client.destination / GENERATIONS_DIR / gen1_prefix).exists()

    # Simulate SIGKILL mid-lab replacement: .old backup + .genome-rollback-keep marker in owned temp dir
    lab_target = client.destination / "labs/sr_1/reads.cram"
    original_bytes = lab_target.read_bytes()
    lab_target.write_bytes(b"NEW-INTERRUPTED-BYTES")
    owned_tmp = client.destination / ".genome-download-tmp.abcdef12"
    owned_tmp.mkdir(mode=0o700)
    (owned_tmp / TEMP_MARKER).write_bytes(TEMP_MARKER_BYTES)
    (owned_tmp / "reads.cram.old").write_bytes(original_bytes)
    (owned_tmp / transaction.ROLLBACK_MARKER).write_bytes(
        encode({
            "schema": transaction.ROLLBACK_SCHEMA,
            "prior_state_sha256": sha(store.state_path(client.destination).read_bytes()),
            "entries": [{"rel": "labs/sr_1/reads.cram", "backup": "reads.cram.old"}],
        })
    )
    assert transaction.sweep_temp_dirs(client.destination) is True
    assert lab_target.read_bytes() == original_bytes
    assert not owned_tmp.exists()


# ---------------------------------------------------------------------------
# Scenario 14: hifi_lab.assess_lab on delivery-wire-v1 manifests
# ---------------------------------------------------------------------------

def test_s14_hifi_lab_assess_lab(tmp_path: Path) -> None:
    remote_root = tmp_path / "remote"
    bam_bytes = b"BAM-HIFI-PAYLOAD" * 8
    bai_bytes = b"BAI-HIFI-INDEX" * 4
    pub = publish_generation(
        remote_root,
        donor="hifi-donor",
        generation=1,
        assays=[
            {"assay_id": "lr_1", "platform": "pacbio_hifi", "calls_sha256": "4" * 64},
        ],
        labs={"labs/lr_1/reads.bam": ("lr_1", bam_bytes, bai_bytes)},
    )
    manifest = pub["manifest"]
    root = tmp_path / "folder"
    (root / "labs/lr_1").mkdir(parents=True)

    # Incomplete before files installed
    assert hifi_lab.assess_lab(root, manifest).status == "incomplete"

    # Installed reads + index pass hash check
    (root / "labs/lr_1/reads.bam").write_bytes(bam_bytes)
    (root / "labs/lr_1/reads.bam.bai").write_bytes(bai_bytes)
    res = hifi_lab.assess_lab(root, manifest, verify_hashes=True)
    assert res.status == "reads"
    assert res.reads_rel == "labs/lr_1/reads.bam"
    assert res.index_rel == "labs/lr_1/reads.bam.bai"

    # Withdrawn returns withdrawal_review
    assert hifi_lab.assess_lab(root, manifest, withdrawn=True).status == "withdrawal_review"

    # Tampered BAM fails verify_hashes
    (root / "labs/lr_1/reads.bam").write_bytes(b"TAMPERED")
    assert hifi_lab.assess_lab(root, manifest, verify_hashes=True).status == "invalid"


# ---------------------------------------------------------------------------
# Scenario 15: START_HERE.md budget/precedence + dry-run + mid-download swap
# ---------------------------------------------------------------------------

def test_s15_start_here_budget_dry_run_and_mid_download_withdrawal(
    fake_genome_sync: FakeGenomeSync, tmp_path: Path
) -> None:
    client = fake_genome_sync
    remote_root = Path(client.environment["FAKE_B2_ROOT"])

    # Verify START_HERE.md byte budget <= 2048 & EVIDENCE.md link in all 3 statuses
    for st in ("ACTIVE", "WAITING", "WITHDRAWN"):
        rendered = store.render_start_here(
            st,
            donor_id="tester",
            generation=1 if st == "ACTIVE" else None,
            manifest_prefix="g1-abcdef012345" if st == "ACTIVE" else None,
            assays=["sr_1", "lr_1"],
            notices=[{"notice_id": "n1", "severity": "withdrawn", "text": "recalled"}],
            withdrawn_generations=[{"generation": 1, "reason": "wrong call"}],
            lab_paths=["labs/sr_1/reads.cram"],
        )
        assert len(rendered.encode("utf-8")) <= store.START_HERE_MAX_BYTES
        assert "[EVIDENCE.md](EVIDENCE.md)" in rendered
        if st == "ACTIVE":
            assert "Precedence:" in rendered
            assert "gene_dossier" in rendered

    # Dry run does not mutate destination
    dry = _run_sync(client, "--dry-run")
    assert "dry run" in dry.stdout
    assert not (client.destination / REPORT).exists()

    # Mid-download withdrawal: swap remote CURRENT.json while genome.duckdb.zst is downloading!
    gen1_sha = json.loads(
        wire.verify_current((remote_root / client.donor / "CURRENT.json").read_bytes(), pubkeys=TEST_PUBKEYS)[2]
    )["active_manifest_sha256"]
    wd_file = tmp_path / "late-CURRENT.json"
    wd_file.write_bytes(
        wire.sign_envelope(
            {
                "schema_version": wire.CURRENT_SCHEMA,
                "donor_id": client.donor,
                "control_seq": 2,
                "active_generation": None,
                "active_manifest_sha256": None,
                "manifest_prefix": None,
                "minimum_generation": 2,
                "withdrawn_generations": [{
                    "generation": 1,
                    "manifest_sha256": gen1_sha,
                    "reason": "mid-download recall",
                    "withdrawn_at": "2026-12-29T13:20:00Z",
                }],
                "notices": [{"notice_id": "n-late", "severity": "withdrawn", "text": "recalled mid-flight"}],
                "published_at": "2026-12-29T13:20:00Z",
            },
            domain=wire.CURRENT_DOMAIN,
            key_id=TEST_BACKUP_KEY_ID,
            private_key=TEST_BACKUP_SEED,
        )
    )
    _run_sync(
        client,
        "--only",
        "results",
        env_extra={"FAKE_B2_SWAP_CURRENT_ON_DB_DOWNLOAD": str(wd_file)},
        expect_ok=False,
    )
    # Activation was withheld AND late withdrawal was durably accepted (no donor_report.txt!)
    assert not (client.destination / REPORT).exists()
    assert store.load_local_state(client.destination)["status"] == "WITHDRAWN"


def test_s16_lab_only_sync_still_records_visible_withdrawal(
    fake_genome_sync: FakeGenomeSync, monkeypatch
) -> None:
    """Even `genome-sync --only lab` records a visible signed withdrawal and unlinks donor_report.txt."""
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])
    remote_root = Path(client.environment["FAKE_B2_ROOT"])
    _run_sync(client)
    gen1_sha = store.load_local_state(client.destination)["active_manifest_sha256"]
    assert (client.destination / REPORT).is_file()

    publish_withdrawal(
        remote_root,
        donor=client.donor,
        control_seq=2,
        minimum_generation=2,
        withdrawn_generations=[{
            "generation": 1,
            "manifest_sha256": gen1_sha,
            "reason": "lab-sync withdrawal check",
            "withdrawn_at": "2026-12-29T13:30:00Z",
        }],
    )
    _run_sync(client, "--only", "lab")
    assert not (client.destination / REPORT).exists()
    assert store.load_local_state(client.destination)["status"] == "WITHDRAWN"
