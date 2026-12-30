"""15-scenario end-to-end suite covering delivery-wire-v1 sync, store, external floor, and stateless query."""

from __future__ import annotations

import errno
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

from genome_sync import query, store, summary, transaction, wire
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
    with pytest.raises(Refused, match="minimum_generation rollback|anti-rollback floor"):
        store.accept_control(client.destination, resurrect, pubkeys=TEST_PUBKEYS)
    # Even on a brand-new folder with zero local CURRENT.json, the external floor STILL refuses!
    fresh_dest = client.destination.parent / "fresh_resurrect"
    with pytest.raises(Refused, match="anti-rollback floor"):
        store.accept_control(fresh_dest, resurrect, pubkeys=TEST_PUBKEYS)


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
    assert report_existed_when_state_written and not any(
        report_existed_when_state_written
    ), "donor_report.txt must be unlinked BEFORE state commit!"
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
# Scenario 8: D11 zero-hash fast query vs --strict-open & local verify tamper detection
# ---------------------------------------------------------------------------

def test_s08_on_disk_db_tampering_caught_at_strict_open_and_verify_with_zero_default_hash(
    fake_genome_sync: FakeGenomeSync, monkeypatch
) -> None:
    """D11: default `query` performs 0 whole-file DB hashes; `--strict-open` and `local verify` catch DB tamper."""
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])
    _run_sync(client)

    # Positive control (D11): default query.run_query runs ZERO whole-file `store.check` and ZERO `verify_signed_database`!
    check_calls: list[Path] = []
    db_verify_calls: list[str] = []
    orig_check = store.check
    orig_verify_db = wire.verify_signed_database

    def spy_check(path: Path, *args, **kwargs):
        check_calls.append(Path(path))
        return orig_check(path, *args, **kwargs)

    def spy_verify_db(*args, **kwargs):
        db_verify_calls.append("called")
        return orig_verify_db(*args, **kwargs)

    monkeypatch.setattr(store, "check", spy_check)
    monkeypatch.setattr(wire, "verify_signed_database", spy_verify_db)

    fast = query.run_query(client.destination, "SELECT 1 AS ok", pubkeys=TEST_PUBKEYS)
    assert fast.rows == [{"ok": 1}]
    assert check_calls == [], f"default query hashed files unexpectedly: {check_calls}"
    assert db_verify_calls == [], "default query ran verify_signed_database unexpectedly"

    # strict_open=True runs full file SHA-256 + verify_signed_database
    strict = query.run_query(client.destination, "SELECT 1 AS ok", pubkeys=TEST_PUBKEYS, strict_open=True)
    assert strict.rows == [{"ok": 1}]
    assert len(check_calls) > 0 and len(db_verify_calls) == 1
    monkeypatch.setattr(store, "check", orig_check)
    monkeypatch.setattr(wire, "verify_signed_database", orig_verify_db)

    # Tamper a row in _internal_claims on disk -> `--strict-open` and `local verify` MUST refuse!
    state = store.load_local_state(client.destination)
    gen_dir = store.generation_dir(client.destination, state["active_prefix"])
    db_file = gen_dir / DB
    os.chmod(gen_dir, 0o700)
    os.chmod(db_file, 0o600)
    with duckdb.connect(str(db_file), config={"disabled_optimizers": "statistics_propagation,common_subplan"}) as con:
        con.execute("UPDATE _internal_claims SET status = 'refused'")
        con.execute("CHECKPOINT")
    os.chmod(db_file, 0o444)
    os.chmod(gen_dir, 0o555)

    res_strict = _run_query_cli(client, "SELECT * FROM clinical_findings", "--strict-open")
    assert res_strict.returncode == 3
    assert "QUERY WITHHELD" in res_strict.stderr

    ver = subprocess.run(
        [str(client.command), "local", "verify", str(client.destination)],
        env=client.environment,
        text=True,
        capture_output=True,
        check=False,
    )
    assert ver.returncode != 0

    # Size-changing corruption is caught even by default O(1) lstat check!
    os.chmod(gen_dir, 0o700)
    os.chmod(db_file, 0o600)
    db_file.write_bytes(b"TRUNCATED")
    os.chmod(db_file, 0o444)
    os.chmod(gen_dir, 0o555)
    res_trunc = _run_query_cli(client, "SELECT 1")
    assert res_trunc.returncode == 3
    assert "QUERY WITHHELD" in res_trunc.stderr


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
# Scenario 14: Opus review closures (BLOCK 3 disk space, WARN 1 floor conflict,
# WARN 2 notice-only withdrawal changes, WARN 3 staged-lab rollback preservation)
# ---------------------------------------------------------------------------

def test_s14_staged_lab_disk_estimate_and_retained_copy_space_guard(
    fake_genome_sync: FakeGenomeSync, tmp_path: Path, monkeypatch
) -> None:
    """BLOCK 3: staged labs renamed in place need 0 extra bytes in NEED_KB, while _retained/ copies still count."""
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])
    remote_root = Path(client.environment["FAKE_B2_ROOT"])
    big_cram = b"C" * (8 * 1024 * 1024)  # 8 MiB
    small_crai = b"CRAI-IDX-" + b"B" * 32
    publish_generation(
        remote_root,
        donor=client.donor,
        generation=1,
        control_seq=1,
        labs={"labs/sr_1/reads.cram": ("sr_1", big_cram, small_crai)},
    )

    # Interrupt sync on .crai -> 8 MiB .cram lands durably in .genome-sync/staged-labs/
    _run_sync(
        client,
        "--jobs",
        "1",
        env_extra={"FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "reads.cram.crai"},
        expect_ok=False,
    )
    assert list((client.destination / ".genome-sync/staged-labs").iterdir())

    # Fake `df` reporting only 2 MiB free (plenty for 41 B .crai + 3 KB results, < 8 MiB staged .cram)
    df_dir = tmp_path / "fake_df_bin"
    df_dir.mkdir()
    fake_df = df_dir / "df"
    fake_df.write_text(
        '#!/bin/sh\necho "Filesystem 1024-blocks Used Available Capacity Mounted on"\n'
        'echo "/dev/fake 1048576 1046528 ${FAKE_FREE_KB:-2048} 99% /"\n',
        encoding="utf-8",
    )
    fake_df.chmod(0o755)
    df_env = {
        "PATH": f"{df_dir}{os.pathsep}{client.environment['PATH']}",
        "FAKE_FREE_KB": "2048",
    }

    # Resuming with only 2 MiB free MUST SUCCEED because staged-labs/ is renamed in place!
    _run_sync(client, "--jobs", "1", env_extra=df_env)
    assert (client.destination / "labs/sr_1/reads.cram").read_bytes() == big_cram

    # Control: retire 8 MiB lab into _retained/ (Gen 2), then re-add it (Gen 3 -> real copy from _retained/)
    publish_generation(remote_root, donor=client.donor, generation=2, control_seq=2, labs={})
    _run_sync(client)
    assert (client.destination / RETAINED_DIR / "labs/sr_1/reads.cram").is_file()
    publish_generation(
        remote_root,
        donor=client.donor,
        generation=3,
        control_seq=3,
        labs={"labs/sr_1/reads.cram": ("sr_1", big_cram, small_crai)},
    )
    low_space = _run_sync(client, "--jobs", "1", env_extra=df_env, expect_ok=False)
    assert "Not enough free disk space" in (low_space.stdout + low_space.stderr)
    _run_sync(client, "--jobs", "1", env_extra={**df_env, "FAKE_FREE_KB": "20480"})
    assert (client.destination / "labs/sr_1/reads.cram").read_bytes() == big_cram


def test_s14b_floor_equal_seq_conflict_notice_withdrawal_changes_and_staged_rollback(
    fake_genome_sync: FakeGenomeSync, tmp_path: Path, monkeypatch
) -> None:
    """WARN 1 (floor last_current_sha256), WARN 2 (notice-only withdrawal changes), WARN 3 (staged-lab rollback)."""
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])

    # WARN 1: Two conflicting signed CURRENT.json envelopes at control_seq=1 -> fresh folder REFUSED by external floor!
    pub_a = publish_generation(
        tmp_path / "w1_a",
        donor="w1-donor",
        generation=1,
        control_seq=1,
        notices=[{"notice_id": "n-1", "severity": "info", "text": "version A"}],
        compress_db=False,
    )
    pub_b = publish_generation(
        tmp_path / "w1_b",
        donor="w1-donor",
        generation=1,
        control_seq=1,
        notices=[{"notice_id": "n-1", "severity": "info", "text": "version B"}],
        compress_db=False,
    )
    store.accept_control(tmp_path / "w1_dest_a", pub_a["raw_current"], pubkeys=TEST_PUBKEYS)
    assert store.load_floor("w1-donor")["last_current_sha256"] == sha(pub_a["raw_current"])
    with pytest.raises(Refused, match="anti-rollback floor conflict"):
        store.accept_control(tmp_path / "w1_dest_b", pub_b["raw_current"], pubkeys=TEST_PUBKEYS)

    # WARN 2: Gen 2 withdrawn ONLY by scoped target_generation=2 notice (not in withdrawn_generations, min_gen=1) ->
    # Gen 3 shipping changes.json comparing Gen 1 -> Gen 3 activates cleanly!
    w2_remote = tmp_path / "w2_remote"
    w2_dest = tmp_path / "w2_dest"
    pub1 = publish_generation(w2_remote / "g1", donor="w2-donor", generation=1, control_seq=1, compress_db=False)
    st1 = store.activate_generation(
        w2_dest, pub1["raw_current"], pub1["raw_manifest"], w2_remote / "g1" / "w2-donor" / pub1["manifest_prefix"],
        pubkeys=TEST_PUBKEYS, expected_donor_id="w2-donor",
    )
    pub2 = publish_generation(w2_remote / "g2", donor="w2-donor", generation=2, control_seq=2, compress_db=False)
    store.activate_generation(
        w2_dest, pub2["raw_current"], pub2["raw_manifest"], w2_remote / "g2" / "w2-donor" / pub2["manifest_prefix"],
        pubkeys=TEST_PUBKEYS, expected_donor_id="w2-donor",
    )
    scoped_wd2 = [{
        "notice_id": "wd-g2",
        "severity": "withdrawn",
        "target_generation": 2,
        "text": "Generation 2 recalled by notice only.",
    }]
    wd2_raw = publish_withdrawal(
        w2_remote / "wd2",
        donor="w2-donor",
        control_seq=3,
        minimum_generation=1,
        withdrawn_generations=[],
        notices=scoped_wd2,
    )
    assert store.accept_control(w2_dest, wd2_raw, pubkeys=TEST_PUBKEYS)["status"] == "WITHDRAWN"
    probe3 = publish_generation(w2_remote / "p3", donor="w2-donor", generation=3, control_seq=4, compress_db=False)
    prebuilt3 = (
        probe3["db_raw"],
        probe3["manifest"]["manifest_signed_tables"],
        probe3["manifest"]["manifest_signed_views"],
    )
    changes_1_to_3 = build_changes_doc(
        donor_id="w2-donor",
        prev_gen=1,
        prev_plan_sha=st1["active_plan_sha256"],
        prev_db_sha=st1["active_db_sha256"],
        curr_gen=3,
        curr_plan_sha=probe3["plan_sha256"],
        curr_db_sha=probe3["db_sha256"],
    )
    pub3 = publish_generation(
        w2_remote / "g3",
        donor="w2-donor",
        generation=3,
        control_seq=4,
        minimum_generation=1,
        withdrawn_generations=[],
        notices=scoped_wd2,
        prebuilt_db=prebuilt3,
        changes_bytes=changes_1_to_3,
        compress_db=False,
    )
    st3 = store.activate_generation(
        w2_dest, pub3["raw_current"], pub3["raw_manifest"], w2_remote / "g3" / "w2-donor" / pub3["manifest_prefix"],
        pubkeys=TEST_PUBKEYS, expected_donor_id="w2-donor",
    )
    assert st3["status"] == "ACTIVE" and st3["active_generation"] == 3

    # WARN 3: Interrupted activation moves newly staged labs BACK into .genome-sync/staged-labs/ (never deletes them!)
    _run_sync(client)
    staged_dir = client.destination / ".genome-sync" / "staged-labs"
    staged_dir.mkdir(parents=True, exist_ok=True)
    staged_blob = staged_dir / "deadbeef.1"
    staged_blob.write_bytes(b"40GB-SIMULATED-READS")
    work = tmp_path / "w3_work"
    work.mkdir()
    (work / "replacements.tsv").write_text(f"labs/lr_new/reads.bam\t{staged_blob}\n", encoding="utf-8")
    with (
        pytest.raises(KeyboardInterrupt),
        transaction.replacing(client.destination, work),
    ):
        assert (client.destination / "labs/lr_new/reads.bam").read_bytes() == b"40GB-SIMULATED-READS"
        assert not staged_blob.exists()
        raise KeyboardInterrupt()
    assert not (client.destination / "labs/lr_new/reads.bam").exists()
    assert staged_blob.read_bytes() == b"40GB-SIMULATED-READS"

    # SIGKILL recovery via sweep_temp_dirs also returns staged lab to .genome-sync/staged-labs/!
    (client.destination / "labs/lr_kill").mkdir(parents=True, exist_ok=True)
    (client.destination / "labs/lr_kill/reads.bam").write_bytes(b"SIGKILL-STAGED-READS")
    (staged_dir / transaction.ROLLBACK_MARKER).write_bytes(
        encode({
            "schema": transaction.ROLLBACK_SCHEMA,
            "prior_state_sha256": sha(store.state_path(client.destination).read_bytes()),
            "entries": [{"rel": "labs/lr_kill/reads.bam", "created": True, "staged": "sigkill.2"}],
        })
    )
    assert transaction.sweep_temp_dirs(client.destination) is True
    assert not (client.destination / "labs/lr_kill/reads.bam").exists()
    assert (staged_dir / "sigkill.2").read_bytes() == b"SIGKILL-STAGED-READS"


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


def test_s17_query_rich_types_duplicate_columns_scrubbing_and_intermediate_symlink(
    fake_genome_sync: FakeGenomeSync, tmp_path: Path, monkeypatch
) -> None:
    """R2 regressions (#148 #1-2, #150 #7): Decimal/date/bytes, dup columns, error scrubbing, intermediate symlinks."""
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])
    _run_sync(client)

    # Decimal, date, timestamp, blob serialize cleanly with exit 0
    res = _run_query_cli(
        client,
        "SELECT 1.25 AS dec_v, DATE '2026-12-29' AS d, "
        "TIMESTAMP '2026-12-29 12:30:00' AS ts, '\\xde\\xad'::BLOB AS b",
    )
    assert res.returncode == 0, res.stderr
    row = json.loads(res.stdout)["rows"][0]
    assert row == {
        "dec_v": "1.25",
        "d": "2026-12-29",
        "ts": "2026-12-29T12:30:00",
        "b": "dead",
    }

    # Duplicate SQL column names disambiguated without dropping values
    dup = _run_query_cli(client, "SELECT 1 AS id, 2 AS id, 3 AS id_2")
    assert dup.returncode == 0, dup.stderr
    assert json.loads(dup.stdout)["rows"] == [{"id": 1, "id_3": 2, "id_2": 3}]

    # Non-finite float & conversion error -> exit 2 with literal row values scrubbed!
    nan_res = _run_query_cli(client, "SELECT 'nan'::DOUBLE AS bad")
    assert nan_res.returncode == 2 and "Folder verification is intact" in nan_res.stderr
    conv_res = _run_query_cli(client, "SELECT CAST('SECRET_PATIENT_VALUE' AS INTEGER)")
    assert conv_res.returncode == 2 and "SECRET_PATIENT_VALUE" not in conv_res.stderr

    # Intermediate symlink in `--allow-dir` is REFUSED fail-closed!
    real_parent = tmp_path / "real_parent"
    (real_parent / "sub").mkdir(parents=True)
    ((real_parent / "sub") / "data.csv").write_text("a\n1\n", encoding="utf-8")
    sym_parent = tmp_path / "sym_parent"
    sym_parent.symlink_to(real_parent)
    inter = _run_query_cli(
        client,
        f"SELECT * FROM read_csv('{sym_parent / 'sub' / 'data.csv'}')",
        "--allow-dir",
        str(sym_parent / "sub"),
    )
    assert inter.returncode == 3 and "QUERY WITHHELD" in inter.stderr

    # Unchanged remote_current_provider performs ZERO writes to .genome-sync/state.json!
    raw_current = store.current_path(client.destination).read_bytes()
    before_mtime = store.state_path(client.destination).lstat().st_mtime_ns
    before_bytes = store.state_path(client.destination).read_bytes()
    ans = query.run_query(
        client.destination,
        "SELECT 1 AS ok",
        pubkeys=TEST_PUBKEYS,
        remote_current_provider=lambda: raw_current,
    )
    assert ans.rows == [{"ok": 1}]
    assert store.state_path(client.destination).read_bytes() == before_bytes
    assert store.state_path(client.destination).lstat().st_mtime_ns == before_mtime


def test_s18_at_rest_withdrawal_deletion_sticky_status_and_dry_run_label(
    fake_genome_sync: FakeGenomeSync, monkeypatch
) -> None:
    """R2 regressions (#150 #1, #2, #5): immediate at-rest DB deletion, sticky WITHDRAWN, accurate dry-run label."""
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])
    remote_root = Path(client.environment["FAKE_B2_ROOT"])
    _run_sync(client)
    state1 = store.load_local_state(client.destination)
    gen1_dir = store.generation_dir(client.destination, state1["active_prefix"])
    assert (gen1_dir / DB).is_file()

    # Publish withdrawal with empty notices=[] and verify --dry-run reports WITHDRAWN (never ACTIVE!)
    wd_raw = publish_withdrawal(
        remote_root,
        donor=client.donor,
        control_seq=2,
        minimum_generation=2,
        notices=[],
        withdrawn_generations=[{
            "generation": 1,
            "manifest_sha256": state1["active_manifest_sha256"],
            "reason": "recalled",
            "withdrawn_at": "2026-12-29T13:00:00Z",
        }],
    )
    dry = _run_sync(client, "--dry-run", "--only", "results")
    assert "Remote status is WITHDRAWN" in dry.stdout
    assert (gen1_dir / DB).is_file()  # dry run did not mutate local files

    # Real accept_control deletes generations/g1-<sha>/genome.duckdb at rest immediately!
    st1 = store.accept_control(client.destination, wd_raw, pubkeys=TEST_PUBKEYS)
    assert st1["status"] == "WITHDRAWN"
    assert not (client.destination / REPORT).exists()
    assert not gen1_dir.exists()

    # Re-accepting identical withdrawal bytes (even with notices=[]) stays sticky WITHDRAWN!
    st2 = store.accept_control(client.destination, wd_raw, pubkeys=TEST_PUBKEYS)
    assert st2["status"] == "WITHDRAWN"
    assert "WITHDRAWN" in (client.destination / GUIDE).read_text(encoding="utf-8")


def test_s19_realistic_start_here_cross_parent_activate_and_readonly_staging_sweep(
    fake_genome_sync: FakeGenomeSync, tmp_path: Path, monkeypatch
) -> None:
    """R2 regressions (#148 #3, #150 #3): START_HERE budget on realistic HiFi metadata, cross-parent activate, 0555 staging sweep."""
    monkeypatch.setenv("XDG_STATE_HOME", fake_genome_sync.environment["XDG_STATE_HOME"])

    # Realistic 3 assays + long BAM/BAI paths never crash and always fit <= 2048 B
    rendered = store.render_start_here(
        "ACTIVE",
        donor_id="donor-long-identifier",
        generation=1,
        manifest_prefix="g1-abcdef012345",
        assays=["illumina_sr_primary", "pacbio_hifi_revio_01", "pacbio_hifi_revio_02"],
        lab_paths=[
            "labs/pacbio_hifi_revio_01/donor_long_sample_hifi_reads.bam",
            "labs/pacbio_hifi_revio_01/donor_long_sample_hifi_reads.bam.bai",
        ],
    )
    assert len(rendered.encode("utf-8")) <= store.START_HERE_MAX_BYTES
    assert "[EVIDENCE.md](EVIDENCE.md)" in rendered

    # Cross-parent activate_generation (staged dir outside generations/) succeeds cleanly!
    pub = publish_generation(tmp_path / "remote2", donor="cross-donor", generation=1, compress_db=False)
    staged_outside = tmp_path / "remote2" / "cross-donor" / pub["manifest_prefix"]
    dest = tmp_path / "dest_cross"
    st = store.activate_generation(
        dest,
        pub["raw_current"],
        pub["raw_manifest"],
        staged_outside,
        pubkeys=TEST_PUBKEYS,
        expected_donor_id="cross-donor",
    )
    assert st["status"] == "ACTIVE" and (dest / REPORT).is_file()

    # Read-only 0o555 `.staging-*` dir inside generations/ is swept cleanly without PermissionError!
    stuck = dest / GENERATIONS_DIR / ".staging-g2-deadbeef0000"
    stuck.mkdir(parents=True)
    (stuck / "partial.bin").write_bytes(b"abc")
    store._chmod_readonly_tree(stuck)
    assert transaction.sweep_temp_dirs(dest) is True
    assert not stuck.exists()


def test_s20_e2e_changes_interval_enforced_prune_scope_damaged_lab_retain_and_waiting_setup(
    fake_genome_sync: FakeGenomeSync, tmp_path: Path, monkeypatch
) -> None:
    """R2 regressions (#148 #4-7): e2e Gen1->Gen2 changes check, --only results --prune, damaged BAM retention, WAITING setup."""
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])
    remote_root = Path(client.environment["FAKE_B2_ROOT"])

    # 1. Initial `setup` on WAITING (active_generation: null) saves config & creds cleanly!
    wait_remote = tmp_path / "wait_remote"
    wait_dest = tmp_path / "wait_dest"
    wait_cfg = tmp_path / "wait_cfg"
    wait_env = {
        **client.environment,
        **SETUP_KEYS,
        "FAKE_B2_ROOT": str(wait_remote),
        "XDG_CONFIG_HOME": str(wait_cfg),
    }
    wait_cur = wire.sign_envelope(
        {
            "schema_version": wire.CURRENT_SCHEMA,
            "donor_id": "wait-donor",
            "control_seq": 1,
            "active_generation": None,
            "active_manifest_sha256": None,
            "manifest_prefix": None,
            "minimum_generation": 0,
            "withdrawn_generations": [],
            "notices": [],
            "published_at": "2026-12-29T12:00:00Z",
        },
        domain=wire.CURRENT_DOMAIN,
        key_id=TEST_ACTIVE_KEY_ID,
        private_key=TEST_ACTIVE_SEED,
    )
    (wait_remote / "wait-donor").mkdir(parents=True)
    (wait_remote / "wait-donor" / "CURRENT.json").write_bytes(wait_cur)
    setup_proc = subprocess.run(
        [str(client.command), "setup", "--yes", "-d", str(wait_dest), "wait-donor"],
        env=wait_env,
        text=True,
        capture_output=True,
        check=False,
    )
    assert setup_proc.returncode == 0, setup_proc.stdout + setup_proc.stderr
    assert (wait_cfg / "genome-sync" / "config.json").is_file()
    # Follow-up `genome-sync sync --yes` activates Gen 1 using saved config!
    publish_generation(wait_remote, donor="wait-donor", generation=1, control_seq=2)
    sync_proc = subprocess.run(
        [str(client.command), "sync", "--yes"],
        env={k: v for k, v in wait_env.items() if k not in SETUP_KEYS},
        text=True,
        capture_output=True,
        check=False,
    )
    assert sync_proc.returncode == 0, sync_proc.stdout + sync_proc.stderr
    assert store.load_local_state(wait_dest)["active_generation"] == 1

    # 2. Replacing a damaged managed lab file WITHOUT --prune retains damaged bytes in _retained/!
    _run_sync(client)
    cram = client.destination / "labs/sr_1/reads.cram"
    cram.write_bytes(b"CORRUPTED-LOCAL-CRAM-1")
    _run_sync(client, "--only", "lab")
    assert cram.read_bytes() == client.payloads["labs/sr_1/reads.cram"]
    ret_cram = client.destination / RETAINED_DIR / "labs/sr_1/reads.cram"
    assert ret_cram.is_file() and ret_cram.read_bytes() == b"CORRUPTED-LOCAL-CRAM-1"
    # Second distinct damage retains under digest-suffixed path without overwriting first!
    cram.write_bytes(b"CORRUPTED-LOCAL-CRAM-2")
    _run_sync(client, "--only", "lab")
    assert ret_cram.read_bytes() == b"CORRUPTED-LOCAL-CRAM-1"
    assert len(store.load_local_state(client.destination)["retained_labs"]) == 2

    # 3. `--only results --prune` MUST NOT delete `_retained/` lab files!
    _run_sync(client, "--only", "results", "--prune")
    assert ret_cram.is_file() and len(store.load_local_state(client.destination)["retained_labs"]) == 2

    # 4. Real end-to-end `_run_sync` Gen 1 -> Gen 2 enforces `changes.json` interval (fails on bad prev_db_sha)!
    state1 = store.load_local_state(client.destination)
    probe2 = publish_generation(remote_root / "_probe_e2e", donor=client.donor, generation=2, control_seq=2)
    prebuilt2 = (
        probe2["db_raw"],
        probe2["manifest"]["manifest_signed_tables"],
        probe2["manifest"]["manifest_signed_views"],
    )
    bad_changes = build_changes_doc(
        donor_id=client.donor,
        prev_gen=1,
        prev_plan_sha=state1["active_plan_sha256"],
        prev_db_sha="0" * 64,
        curr_gen=2,
        curr_plan_sha=probe2["plan_sha256"],
        curr_db_sha=probe2["db_sha256"],
    )
    publish_generation(
        remote_root,
        donor=client.donor,
        generation=2,
        control_seq=2,
        prebuilt_db=prebuilt2,
        changes_bytes=bad_changes,
    )
    bad_sync = _run_sync(client, "--only", "results", expect_ok=False)
    assert "changes.json interval mismatch" in (bad_sync.stdout + bad_sync.stderr)


def test_s21_summary_rejects_corrupt_cursor_and_ignores_same_gen_control_bump(
    fake_genome_sync: FakeGenomeSync, monkeypatch, capsys
) -> None:
    """R2 secondary hardening: corrupt interactive cursor fails closed; same-gen notice bump is quiet."""
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])
    remote_root = Path(client.environment["FAKE_B2_ROOT"])
    _run_sync(client)
    summary.present(client.destination, client.donor, pubkeys=TEST_PUBKEYS)
    assert "Report:" in capsys.readouterr().out

    # Notice-only control_seq bump on same Gen 1 does NOT falsely emit "No complete comparison"!
    state1 = store.load_local_state(client.destination)
    cur2 = wire.sign_envelope(
        {
            "schema_version": wire.CURRENT_SCHEMA,
            "donor_id": client.donor,
            "control_seq": 2,
            "active_generation": 1,
            "active_manifest_sha256": state1["active_manifest_sha256"],
            "manifest_prefix": state1["active_prefix"],
            "minimum_generation": 1,
            "withdrawn_generations": [],
            "notices": [{"notice_id": "n-info", "severity": "info", "text": "informational note"}],
            "published_at": "2026-12-29T13:45:00Z",
        },
        domain=wire.CURRENT_DOMAIN,
        key_id=TEST_ACTIVE_KEY_ID,
        private_key=TEST_ACTIVE_SEED,
    )
    (remote_root / client.donor / "CURRENT.json").write_bytes(cur2)
    store.accept_control(client.destination, cur2, pubkeys=TEST_PUBKEYS)
    summary.present(client.destination, client.donor, pubkeys=TEST_PUBKEYS)
    out = capsys.readouterr().out
    assert "Report:" in out and "No complete comparison" not in out

    # Corrupt interactive cursor raises Refused instead of silently resetting!
    (store.state_dir(client.destination) / summary.INTERACTIVE_CURSOR).write_bytes(b"{}")
    with pytest.raises(Refused, match="corrupt interactive summary cursor"):
        summary.present(client.destination, client.donor, pubkeys=TEST_PUBKEYS)


# ---------------------------------------------------------------------------
# Audit BLOCK positive controls: B2, B3, B4, B5, B6, B9, B11, B12, B13, B14, B15
# ---------------------------------------------------------------------------

def test_b2_key_revocation_recovery_uses_external_floor_and_fails_closed_without_it(
    fake_genome_sync: FakeGenomeSync, monkeypatch
) -> None:
    """B2: dropping revoked key lets backup-signed Gen 2 activate iff external floor exists."""
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])
    remote_root = Path(client.environment["FAKE_B2_ROOT"])
    _run_sync(client)

    backup_only = {TEST_BACKUP_KEY_ID: TEST_PUBKEYS[TEST_BACKUP_KEY_ID]}
    # verify_local remains strict against local CURRENT.json signed by dropped active key
    with pytest.raises(Refused, match="unknown signing key_id"):
        store.verify_local(client.destination, pubkeys=backup_only)

    # Publish Gen 2 signed by backup key and sync with backup-only keys -> succeeds via external floor!
    publish_generation(
        remote_root,
        donor=client.donor,
        generation=2,
        control_seq=2,
        key_id=TEST_BACKUP_KEY_ID,
        seed=TEST_BACKUP_SEED,
    )
    _run_sync(
        client,
        "--only",
        "results",
        env_extra={"GENOME_SYNC_OPERATOR_KEYS": json.dumps(backup_only, sort_keys=True)},
    )
    assert store.load_local_state(client.destination)["active_generation"] == 2
    assert store.verify_local(client.destination, pubkeys=backup_only)["generation"] == 2

    # If local CURRENT.json is untrusted AND external floor is missing -> MUST fail closed!
    store.floor_path(client.donor).unlink()
    active_only = {TEST_ACTIVE_KEY_ID: TEST_PUBKEYS[TEST_ACTIVE_KEY_ID]}
    with pytest.raises(Refused, match="no external anti-rollback floor"):
        store.load_local_current(
            client.destination,
            pubkeys=active_only,
            expected_donor_id=client.donor,
            allow_untrusted_prior=True,
        )


def test_b3_orphan_generation_reclaimed_and_mid_download_staging_deleted(
    fake_genome_sync: FakeGenomeSync, tmp_path: Path, monkeypatch
) -> None:
    """B3: crash-orphan generations/g*-* dir is reclaimed; mid-download withdrawal deletes .staging-* immediately."""
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])
    remote_root = Path(client.environment["FAKE_B2_ROOT"])
    _run_sync(client)

    # Plant an untracked crash-orphan generation directory inside generations/
    orphan = client.destination / GENERATIONS_DIR / "g99-deadbeefcafe"
    orphan.mkdir(parents=True)
    (orphan / DB).write_bytes(b"ORPHAN-DB")
    store._chmod_readonly_tree(orphan)
    assert orphan.is_dir()

    reclaimed = store.reclaim_generations(client.destination)
    assert "g99-deadbeefcafe" in reclaimed
    assert not orphan.exists()

    # Mid-download withdrawal deletes .staging-* immediately (not left behind until next sync!)
    state1 = store.load_local_state(client.destination)
    publish_generation(remote_root, donor=client.donor, generation=2, control_seq=2)
    wd_file = tmp_path / "b3-wd.json"
    wd_file.write_bytes(
        wire.sign_envelope(
            {
                "schema_version": wire.CURRENT_SCHEMA,
                "donor_id": client.donor,
                "control_seq": 3,
                "active_generation": None,
                "active_manifest_sha256": None,
                "manifest_prefix": None,
                "minimum_generation": 3,
                "withdrawn_generations": [{
                    "generation": 1,
                    "manifest_sha256": state1["active_manifest_sha256"],
                    "reason": "mid-flight recall",
                    "withdrawn_at": "2026-12-29T14:00:00Z",
                }],
                "notices": [{"notice_id": "n-b3", "severity": "withdrawn", "text": "recalled"}],
                "published_at": "2026-12-29T14:00:00Z",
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
    assert not list((client.destination / GENERATIONS_DIR).glob(".staging-*"))


def test_b4_offline_query_warning_start_here_wording_and_max_age_hours(
    fake_genome_sync: FakeGenomeSync, monkeypatch
) -> None:
    """B4: honest offline START_HERE wording, stderr warning + freshness.warning, and --max-age-hours gate."""
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])
    _run_sync(client)

    guide = (client.destination / GUIDE).read_text(encoding="utf-8")
    assert "offline — checks local withdrawals" in guide

    # Normal offline query succeeds, emits stderr warning, and sets freshness.warning
    res = _run_query_cli(client, "SELECT 1 AS ok")
    assert res.returncode == 0, res.stderr
    assert "offline query" in res.stderr
    payload = json.loads(res.stdout)
    assert payload["freshness"]["offline"] is True
    assert "offline" in payload["freshness"]["warning"]

    # Fresh snapshot passes --max-age-hours 24
    ok_fresh = _run_query_cli(client, "SELECT 1 AS ok", "--max-age-hours", "24")
    assert ok_fresh.returncode == 0, ok_fresh.stderr

    # Backdate state.json checked_at by 48h -> --max-age-hours 12 refuses with exit 3!
    st = store.load_local_state(client.destination)
    st["checked_at"] = "2020-01-01T00:00:00Z"
    store.put(store.state_path(client.destination), encode(st))
    stale = _run_query_cli(client, "SELECT 1 AS ok", "--max-age-hours", "12")
    assert stale.returncode == 3 and "QUERY WITHHELD" in stale.stderr and "offline snapshot" in stale.stderr


def test_b5_withdrawal_epoch_rollback_and_ledger_mismatch_refused_in_store(
    fake_genome_sync: FakeGenomeSync, tmp_path: Path, monkeypatch
) -> None:
    """B5: activate_generation and verify_local enforce monotonic withdrawal_epoch & ledger digest."""
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])
    remote_root = tmp_path / "b5_remote"
    dest = tmp_path / "b5_dest"

    pub1 = publish_generation(
        remote_root,
        donor="b5-donor",
        generation=1,
        control_seq=1,
        withdrawal_epoch=7,
        applied_ledger_sha256="c" * 64,
        compress_db=False,
    )
    store.activate_generation(
        dest,
        pub1["raw_current"],
        pub1["raw_manifest"],
        remote_root / "b5-donor" / pub1["manifest_prefix"],
        pubkeys=TEST_PUBKEYS,
        expected_donor_id="b5-donor",
    )
    floor = store.load_floor("b5-donor")
    assert floor["highest_withdrawal_epoch"] == 7
    assert floor["highest_withdrawal_ledger_sha256"] == "c" * 64

    # Gen 2 with rolled-back withdrawal_epoch=3 MUST be refused!
    pub_rollback = publish_generation(
        remote_root / "_rb",
        donor="b5-donor",
        generation=2,
        control_seq=2,
        withdrawal_epoch=3,
        applied_ledger_sha256="d" * 64,
        compress_db=False,
    )
    with pytest.raises(Refused, match="withdrawal_epoch rollback"):
        store.activate_generation(
            dest,
            pub_rollback["raw_current"],
            pub_rollback["raw_manifest"],
            remote_root / "_rb" / "b5-donor" / pub_rollback["manifest_prefix"],
            pubkeys=TEST_PUBKEYS,
            expected_donor_id="b5-donor",
        )

    # Gen 2 with equal epoch=7 but different ledger digest MUST be refused!
    pub_mismatch = publish_generation(
        remote_root / "_mm",
        donor="b5-donor",
        generation=2,
        control_seq=2,
        withdrawal_epoch=7,
        applied_ledger_sha256="e" * 64,
        compress_db=False,
    )
    with pytest.raises(Refused, match="applied_ledger_sha256 mismatch"):
        store.activate_generation(
            dest,
            pub_mismatch["raw_current"],
            pub_mismatch["raw_manifest"],
            remote_root / "_mm" / "b5-donor" / pub_mismatch["manifest_prefix"],
            pubkeys=TEST_PUBKEYS,
            expected_donor_id="b5-donor",
        )

    # Gen 2 advancing epoch=8 with new ledger succeeds!
    pub_ok = publish_generation(
        remote_root / "_ok",
        donor="b5-donor",
        generation=2,
        control_seq=2,
        withdrawal_epoch=8,
        applied_ledger_sha256="f" * 64,
        compress_db=False,
    )
    st2 = store.activate_generation(
        dest,
        pub_ok["raw_current"],
        pub_ok["raw_manifest"],
        remote_root / "_ok" / "b5-donor" / pub_ok["manifest_prefix"],
        pubkeys=TEST_PUBKEYS,
        expected_donor_id="b5-donor",
    )
    assert st2["active_generation"] == 2
    assert store.load_floor("b5-donor")["highest_withdrawal_epoch"] == 8


def test_b6_active_notices_rendered_and_d4_scoped_withdrawn_notice_behavior(
    fake_genome_sync: FakeGenomeSync, tmp_path: Path, monkeypatch
) -> None:
    """B6 & D4: ACTIVE renders info/warning notices; unscoped withdrawn notice on active gen refused; scoped Gen 1 notice does NOT block Gen 2."""
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])
    _run_sync(client)
    state1 = store.load_local_state(client.destination)

    # Info/warning notice while ACTIVE is rendered in START_HERE.md within 2048 B
    warn_cur = wire.sign_envelope(
        {
            "schema_version": wire.CURRENT_SCHEMA,
            "donor_id": client.donor,
            "control_seq": 2,
            "active_generation": 1,
            "active_manifest_sha256": state1["active_manifest_sha256"],
            "manifest_prefix": state1["active_prefix"],
            "minimum_generation": 1,
            "withdrawn_generations": [],
            "notices": [{"notice_id": "n-warn", "severity": "warning", "text": "Review PGx addendum"}],
            "published_at": "2026-12-29T13:10:00Z",
        },
        domain=wire.CURRENT_DOMAIN,
        key_id=TEST_ACTIVE_KEY_ID,
        private_key=TEST_ACTIVE_SEED,
    )
    st_warn = store.accept_control(client.destination, warn_cur, pubkeys=TEST_PUBKEYS)
    assert st_warn["status"] == "ACTIVE"
    guide_bytes = (client.destination / GUIDE).read_bytes()
    assert len(guide_bytes) <= store.START_HERE_MAX_BYTES
    assert b"Review PGx addendum" in guide_bytes

    # Contradictory CURRENT.json (active_generation=1 + unscoped severity=='withdrawn' notice) is REFUSED fail-closed!
    wd_notice_cur = wire.sign_envelope(
        {
            "schema_version": wire.CURRENT_SCHEMA,
            "donor_id": client.donor,
            "control_seq": 3,
            "active_generation": 1,
            "active_manifest_sha256": state1["active_manifest_sha256"],
            "manifest_prefix": state1["active_prefix"],
            "minimum_generation": 1,
            "withdrawn_generations": [],
            "notices": [{"notice_id": "n-wd", "severity": "withdrawn", "text": "Hold pending review"}],
            "published_at": "2026-12-29T13:15:00Z",
        },
        domain=wire.CURRENT_DOMAIN,
        key_id=TEST_ACTIVE_KEY_ID,
        private_key=TEST_ACTIVE_SEED,
    )
    with pytest.raises(Refused, match="blocks active_generation 1"):
        store.accept_control(client.destination, wd_notice_cur, pubkeys=TEST_PUBKEYS)

    # activate_generation also refuses activating when a withdrawn notice blocks active_generation!
    pub_bad = publish_generation(
        tmp_path / "b6_remote",
        donor="b6-donor",
        generation=1,
        control_seq=1,
        notices=[{"notice_id": "n-wd2", "severity": "withdrawn", "text": "withdrawn notice"}],
        compress_db=False,
    )
    with pytest.raises(Refused, match="blocks active_generation 1"):
        store.activate_generation(
            tmp_path / "b6_dest",
            pub_bad["raw_current"],
            pub_bad["raw_manifest"],
            tmp_path / "b6_remote" / "b6-donor" / pub_bad["manifest_prefix"],
            pubkeys=TEST_PUBKEYS,
            expected_donor_id="b6-donor",
        )

    # D4 positive control: Gen 1 withdrawn, then replacement Gen 2 carrying scoped target_generation=1
    # withdrawn notice activates cleanly!
    wd_entries = [{
        "generation": 1,
        "manifest_sha256": state1["active_manifest_sha256"],
        "reason": "gen 1 recalled",
        "withdrawn_at": "2026-12-29T13:15:00Z",
    }]
    scoped_notice = [{
        "notice_id": "wd-gen1",
        "severity": "withdrawn",
        "target_generation": 1,
        "text": "Generation 1 recalled; superseded by generation 2.",
    }]
    wd_raw = publish_withdrawal(
        tmp_path / "d4_wd",
        donor=client.donor,
        control_seq=3,
        minimum_generation=2,
        withdrawn_generations=wd_entries,
        notices=scoped_notice,
    )
    st_wd = store.accept_control(client.destination, wd_raw, pubkeys=TEST_PUBKEYS)
    assert st_wd["status"] == "WITHDRAWN"
    assert not (client.destination / REPORT).exists()

    pub_gen2 = publish_generation(
        tmp_path / "d4_gen2",
        donor=client.donor,
        generation=2,
        control_seq=4,
        minimum_generation=2,
        withdrawn_generations=wd_entries,
        notices=scoped_notice,
        compress_db=False,
    )
    st_gen2 = store.activate_generation(
        client.destination,
        pub_gen2["raw_current"],
        pub_gen2["raw_manifest"],
        tmp_path / "d4_gen2" / client.donor / pub_gen2["manifest_prefix"],
        pubkeys=TEST_PUBKEYS,
        expected_donor_id=client.donor,
    )
    assert st_gen2["status"] == "ACTIVE" and st_gen2["active_generation"] == 2
    assert (client.destination / REPORT).is_file()
    res_q = _run_query_cli(client, "SELECT claim_id FROM clinical_findings")
    assert res_q.returncode == 0 and json.loads(res_q.stdout)["rows"] == [{"claim_id": "acmg/sf/BRCA1"}]


def test_d3_routine_upgrade_preserves_active_gen1_until_gen2_activates(
    fake_genome_sync: FakeGenomeSync, monkeypatch
) -> None:
    """D3: routine Gen 1 -> Gen 2 upgrade (minimum_generation unchanged) keeps Gen 1 ACTIVE until Gen 2 activates."""
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])
    remote_root = Path(client.environment["FAKE_B2_ROOT"])
    _run_sync(client)
    st1 = store.load_local_state(client.destination)
    gen1_prefix = st1["active_prefix"]
    gen1_dir = store.generation_dir(client.destination, gen1_prefix)
    gen1_report = (client.destination / REPORT).read_bytes()

    # Publish routine upgrade Gen 2 (minimum_generation stays 1, withdrawn_generations=[])
    pub2 = publish_generation(
        remote_root,
        donor=client.donor,
        generation=2,
        control_seq=2,
        report_text="Donor Report Gen 2\n",
    )
    assert pub2["current"]["minimum_generation"] == 1

    # Interrupt Gen 2 sync during genome.duckdb.zst download -> Gen 1 MUST remain ACTIVE & intact!
    _run_sync(
        client,
        "--only",
        "results",
        env_extra={"FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "genome.duckdb.zst"},
        expect_ok=False,
    )
    st_mid = store.load_local_state(client.destination)
    assert st_mid["status"] == "ACTIVE"
    assert st_mid["active_generation"] == 1
    assert st_mid["active_prefix"] == gen1_prefix
    assert st_mid["unresolved_control"]["target_generation"] == 2
    assert (client.destination / REPORT).read_bytes() == gen1_report
    assert (gen1_dir / DB).is_file()
    guide = (client.destination / GUIDE).read_text(encoding="utf-8")
    assert "DO NOT CITE" not in guide and "WITHDRAWN" not in guide

    # Default query STILL serves Gen 1 cleanly with freshness.update_available == True!
    res = _run_query_cli(client, "SELECT claim_id FROM clinical_findings")
    assert res.returncode == 0, res.stderr
    payload = json.loads(res.stdout)
    assert payload["rows"] == [{"claim_id": "acmg/sf/BRCA1"}]
    assert payload["freshness"]["generation"] == 1
    assert payload["freshness"]["update_available"] is True

    # Completing sync cleanly activates Gen 2 and clears update_available
    _run_sync(client, "--only", "results")
    st2 = store.load_local_state(client.destination)
    assert st2["status"] == "ACTIVE" and st2["active_generation"] == 2
    assert st2["unresolved_control"] is None
    assert not gen1_dir.exists()
    res2 = _run_query_cli(client, "SELECT claim_id FROM clinical_findings")
    assert res2.returncode == 0
    assert json.loads(res2.stdout)["freshness"]["update_available"] is False


def test_b9_replacement_after_withdrawn_gen_with_earlier_changes_base_succeeds(
    fake_genome_sync: FakeGenomeSync, monkeypatch, capsys
) -> None:
    """B9: Gen 1 -> Gen 2 -> Gen 2 withdrawn -> Gen 3 comparing Gen 1 -> Gen 3 activates & summarizes cleanly."""
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])
    remote_root = Path(client.environment["FAKE_B2_ROOT"])

    # Activate Gen 1, then Gen 2
    _run_sync(client, "--only", "results")
    st1 = store.load_local_state(client.destination)
    publish_generation(remote_root, donor=client.donor, generation=2, control_seq=2)
    _run_sync(client, "--only", "results")
    st2 = store.load_local_state(client.destination)
    summary.present(client.destination, client.donor, pubkeys=TEST_PUBKEYS)
    capsys.readouterr()

    # Withdraw Gen 2
    wd_entries = [{
        "generation": 2,
        "manifest_sha256": st2["active_manifest_sha256"],
        "reason": "gen2 recalled",
        "withdrawn_at": "2026-12-29T13:30:00Z",
    }]
    publish_withdrawal(
        remote_root,
        donor=client.donor,
        control_seq=3,
        minimum_generation=3,
        withdrawn_generations=wd_entries,
    )
    _run_sync(client, "--only", "results")
    assert store.load_local_state(client.destination)["status"] == "WITHDRAWN"

    # Publish replacement Gen 3 whose changes.json diffs Gen 1 -> Gen 3 (skipping withdrawn Gen 2!)
    probe3 = publish_generation(remote_root / "_probe3", donor=client.donor, generation=3, control_seq=4)
    prebuilt3 = (
        probe3["db_raw"],
        probe3["manifest"]["manifest_signed_tables"],
        probe3["manifest"]["manifest_signed_views"],
    )
    changes_1_to_3 = build_changes_doc(
        donor_id=client.donor,
        prev_gen=1,
        prev_plan_sha=st1["active_plan_sha256"],
        prev_db_sha=st1["active_db_sha256"],
        curr_gen=3,
        curr_plan_sha=probe3["plan_sha256"],
        curr_db_sha=probe3["db_sha256"],
    )
    publish_generation(
        remote_root,
        donor=client.donor,
        generation=3,
        control_seq=4,
        minimum_generation=3,
        withdrawn_generations=wd_entries,
        prebuilt_db=prebuilt3,
        changes_bytes=changes_1_to_3,
        changes_md=b"# Changes Gen 1 -> Gen 3\n",
    )
    _run_sync(client, "--only", "results")
    st3 = store.load_local_state(client.destination)
    assert st3["status"] == "ACTIVE" and st3["active_generation"] == 3

    # Interactive summary notes incomplete comparison for Gen 2 -> Gen 3 without crashing!
    summary.present(client.destination, client.donor, pubkeys=TEST_PUBKEYS)
    out = capsys.readouterr().out
    assert "Report:" in out and "No complete comparison" in out


def test_b11_tampered_state_json_owned_generations_traversal_rejected(
    fake_genome_sync: FakeGenomeSync, tmp_path: Path, monkeypatch
) -> None:
    """B11: tampered state.json with external/traversal owned_generations is refused and external dir untouched."""
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])
    _run_sync(client)

    victim = tmp_path / "do_not_delete"
    victim.mkdir()
    (victim / "precious.txt").write_text("keep", encoding="utf-8")

    for bad_prefix in (str(victim), f"../../{victim.name}", "../escape"):
        st = store.load_local_state(client.destination)
        bad_state = dict(st, owned_generations=[st["active_prefix"], bad_prefix])
        store.put(store.state_path(client.destination), encode(bad_state))
        with pytest.raises(Refused, match="invalid generation prefix"):
            store.load_local_state(client.destination)
        with pytest.raises(Refused, match="invalid generation prefix"):
            store.reclaim_generations(client.destination)
        assert (victim / "precious.txt").read_text(encoding="utf-8") == "keep"
        # Restore valid state for next iteration
        store.put(store.state_path(client.destination), encode(st))


def test_b12_explain_analyze_copy_to_file_blocked(
    fake_genome_sync: FakeGenomeSync, tmp_path: Path, monkeypatch
) -> None:
    """B12: EXPLAIN ANALYZE COPY (...) TO '<allowed>/pwned.txt' is refused with zero files written."""
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])
    _run_sync(client)

    allowed_dir = tmp_path / "allowed"
    allowed_dir.mkdir()
    out_file = allowed_dir / "pwned.txt"
    with pytest.raises(query.SQLQueryError, match="read-only SELECT"):
        query.run_query(
            client.destination,
            f"EXPLAIN ANALYZE COPY (SELECT 1) TO '{out_file}'",
            pubkeys=TEST_PUBKEYS,
            allowed_directories=[allowed_dir],
        )
    assert not out_file.exists()


def test_b13_concurrent_sync_blocked_without_sweeping_active_staging(
    fake_genome_sync: FakeGenomeSync, monkeypatch
) -> None:
    """B13: a second sync on the same destination fails immediately and leaves in-flight temp/staging untouched."""
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])
    _run_sync(client)

    # Plant in-flight temp and staging directories simulating an active sync holding sync.lock
    inflight_tmp = client.destination / ".genome-download-tmp.active99"
    inflight_tmp.mkdir(mode=0o700)
    (inflight_tmp / TEMP_MARKER).write_bytes(TEMP_MARKER_BYTES)
    inflight_stage = client.destination / GENERATIONS_DIR / ".staging-g2-abcdef012345"
    inflight_stage.mkdir(parents=True)
    (inflight_stage / "partial").write_bytes(b"in-flight")

    with store.sync_lock(client.destination):
        res = _run_sync(client, expect_ok=False)
        assert "already running" in (res.stdout + res.stderr)
        assert inflight_tmp.is_dir() and inflight_stage.is_dir()


def test_b14_new_lab_atomic_rollback_and_precommit_enospc_preserves_retired_lab(
    fake_genome_sync: FakeGenomeSync, tmp_path: Path, monkeypatch
) -> None:
    """B14: new lab rolled back on publish failure/SIGKILL; retired lab untouched if state.json write fails."""
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])
    remote_root = Path(client.environment["FAKE_B2_ROOT"])
    _run_sync(client)

    # 1. New lab installed via transaction.replacing() is deleted on rollback when state.json is unchanged
    work = tmp_path / "work_new"
    work.mkdir()
    temp_dir = client.destination / ".genome-download-tmp.newlab01"
    temp_dir.mkdir(mode=0o700)
    (temp_dir / TEMP_MARKER).write_bytes(TEMP_MARKER_BYTES)
    staged_new = temp_dir / "new.bam"
    staged_new.write_bytes(b"NEW-LAB-PAYLOAD")
    (work / "replacements.tsv").write_text(f"labs/lr_new/reads.bam\t{staged_new}\n", encoding="utf-8")

    with (
        pytest.raises(RuntimeError, match="boom"),
        transaction.replacing(client.destination, work),
    ):
        assert (client.destination / "labs/lr_new/reads.bam").read_bytes() == b"NEW-LAB-PAYLOAD"
        raise RuntimeError("boom")
    assert not (client.destination / "labs/lr_new/reads.bam").exists()

    # 2. SIGKILL recovery removes newly created lab recorded with created=True
    (client.destination / "labs/lr_kill").mkdir(parents=True)
    (client.destination / "labs/lr_kill/reads.bam").write_bytes(b"KILL-LAB")
    kill_tmp = client.destination / ".genome-download-tmp.killlab1"
    kill_tmp.mkdir(mode=0o700)
    (kill_tmp / TEMP_MARKER).write_bytes(TEMP_MARKER_BYTES)
    (kill_tmp / transaction.ROLLBACK_MARKER).write_bytes(
        encode({
            "schema": transaction.ROLLBACK_SCHEMA,
            "prior_state_sha256": sha(store.state_path(client.destination).read_bytes()),
            "entries": [{"rel": "labs/lr_kill/reads.bam", "created": True}],
        })
    )
    assert transaction.sweep_temp_dirs(client.destination) is True
    assert not (client.destination / "labs/lr_kill/reads.bam").exists()

    # 3. Simulated ENOSPC on state.json commit leaves retired lab file untouched in labs/!
    pub2 = publish_generation(
        remote_root / "_b14_drop",
        donor=client.donor,
        generation=2,
        control_seq=2,
        labs={},
        compress_db=False,
    )
    src_stage = remote_root / "_b14_drop" / client.donor / pub2["manifest_prefix"]
    stage_try1 = tmp_path / "b14_stage1"
    stage_try2 = tmp_path / "b14_stage2"
    shutil.copytree(src_stage, stage_try1)
    shutil.copytree(src_stage, stage_try2)
    orig_put = store.put

    def fail_state_put(path: Path, data: bytes, *args, **kwargs):
        if path == store.state_path(client.destination):
            raise OSError(errno.ENOSPC, "No space left on device")
        return orig_put(path, data, *args, **kwargs)

    monkeypatch.setattr(store, "put", fail_state_put)
    with pytest.raises(OSError, match="No space left"):
        store.activate_generation(
            client.destination,
            pub2["raw_current"],
            pub2["raw_manifest"],
            stage_try1,
            pubkeys=TEST_PUBKEYS,
            expected_donor_id=client.donor,
            labs_synced=True,
            prune_labs=True,
        )
    # Retired lab MUST still be intact because state.json never committed!
    assert (client.destination / "labs/sr_1/reads.cram").read_bytes() == client.payloads["labs/sr_1/reads.cram"]

    # After space is restored, activate_generation commits state and runs post-commit lab cleanup!
    monkeypatch.setattr(store, "put", orig_put)
    store.activate_generation(
        client.destination,
        pub2["raw_current"],
        pub2["raw_manifest"],
        stage_try2,
        pubkeys=TEST_PUBKEYS,
        expected_donor_id=client.donor,
        labs_synced=True,
        prune_labs=True,
    )
    assert not (client.destination / "labs/sr_1/reads.cram").exists()
    assert store.load_local_state(client.destination).get("pending_lab_cleanup") is None


def test_b15_damaged_active_generation_repaired_atomically_on_resync(
    fake_genome_sync: FakeGenomeSync, monkeypatch
) -> None:
    """B15: corrupting active 0o555 generations/<prefix>/genome.duckdb is detected and atomically repaired on resync."""
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])
    _run_sync(client)

    st = store.load_local_state(client.destination)
    gen_dir = store.generation_dir(client.destination, st["active_prefix"])
    db_file = gen_dir / DB
    os.chmod(gen_dir, 0o700)
    os.chmod(db_file, 0o600)
    db_file.write_bytes(b"CORRUPTED-DUCKDB")
    os.chmod(db_file, 0o444)
    os.chmod(gen_dir, 0o555)

    # Confirm damaged generation fails verify_local
    with pytest.raises(Refused):
        store.verify_local(client.destination, pubkeys=TEST_PUBKEYS)

    # Re-running genome-sync detects damage, re-downloads, atomically swaps .damaged-*, and restores clean state!
    _run_sync(client, "--only", "results")
    info = store.verify_local(client.destination, pubkeys=TEST_PUBKEYS)
    assert info["generation"] == 1
    assert not list((client.destination / GENERATIONS_DIR).glob(".damaged-*"))
    res = _run_query_cli(client, "SELECT claim_id FROM clinical_findings")
    assert res.returncode == 0 and json.loads(res.stdout)["rows"] == [{"claim_id": "acmg/sf/BRCA1"}]


def test_r2_resumable_staged_labs_reclaim_order_and_e2e_withdrawn_notice(
    fake_genome_sync: FakeGenomeSync, tmp_path: Path, monkeypatch
) -> None:
    """R2 controls: interrupted multi-lab sync resumes without redownloading; reclaim deletes withdrawn DB before lab cleanup; E2E withdrawn notice sync."""
    client = fake_genome_sync
    monkeypatch.setenv("XDG_STATE_HOME", client.environment["XDG_STATE_HOME"])
    remote_root = Path(client.environment["FAKE_B2_ROOT"])

    # 1. R2 BLOCK 1: Interrupt first sync on the 2nd lab file (.crai) -> 1st lab (.cram) is staged durably,
    # NOT exposed in live labs/, and NEVER re-downloaded on resume!
    log1 = tmp_path / "dl1.log"
    _run_sync(
        client,
        "--jobs",
        "1",
        env_extra={
            "FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "reads.cram.crai",
            "FAKE_B2_DOWNLOAD_LOG": str(log1),
        },
        expect_ok=False,
    )
    assert not (client.destination / "labs/sr_1/reads.cram").exists()
    assert list((client.destination / ".genome-sync/staged-labs").iterdir())

    log2 = tmp_path / "dl2.log"
    _run_sync(client, "--jobs", "1", env_extra={"FAKE_B2_DOWNLOAD_LOG": str(log2)})
    assert (client.destination / "labs/sr_1/reads.cram").read_bytes() == client.payloads["labs/sr_1/reads.cram"]
    assert (client.destination / "labs/sr_1/reads.cram.crai").read_bytes() == client.payloads["labs/sr_1/reads.cram.crai"]
    assert not (client.destination / ".genome-sync/staged-labs").exists()
    # reads.cram was reused from .genome-sync/staged-labs/ with ZERO B2 re-download!
    downloaded_on_resume = log2.read_text(encoding="utf-8")
    assert "reads.cram.crai" in downloaded_on_resume
    assert not any(line.endswith("reads.cram") for line in downloaded_on_resume.splitlines())

    # 2. R2 BLOCK 3: Failing lab cleanup NEVER prevents reclaim_generations from deleting a withdrawn generation!
    state1 = store.load_local_state(client.destination)
    gen1_dir = store.generation_dir(client.destination, state1["active_prefix"])
    assert gen1_dir.is_dir()

    # E2E sync of signed withdrawal with scoped withdrawn notice transitions cleanly to WITHDRAWN!
    wd_notice = wire.sign_envelope(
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
                "manifest_sha256": state1["active_manifest_sha256"],
                "reason": "e2e recall",
                "withdrawn_at": "2026-12-29T14:30:00Z",
            }],
            "notices": [{
                "notice_id": "n-e2e-wd",
                "severity": "withdrawn",
                "target_generation": 1,
                "text": "Withdrawn notice E2E",
            }],
            "published_at": "2026-12-29T14:30:00Z",
        },
        domain=wire.CURRENT_DOMAIN,
        key_id=TEST_ACTIVE_KEY_ID,
        private_key=TEST_ACTIVE_SEED,
    )
    (remote_root / client.donor / "CURRENT.json").write_bytes(wd_notice)

    # Plant a pending lab cleanup that raises OSError during _apply_pending_lab_cleanup, and prove
    # reclaim_generations STILL deletes the withdrawn generation directory first!
    st_with_pending = dict(
        state1,
        pending_lab_cleanup={"retire": {"labs/sr_1/reads.cram": state1["owned_labs"]["labs/sr_1/reads.cram"]}, "prune": False},
    )
    store.put(store.state_path(client.destination), encode(st_with_pending, wire=True))
    orig_apply = store._apply_pending_lab_cleanup
    monkeypatch.setattr(store, "_apply_pending_lab_cleanup", lambda _r: (_ for _ in ()).throw(OSError("simulated ENOSPC")))
    with pytest.raises(OSError, match="simulated ENOSPC"):
        store.accept_control(client.destination, wd_notice, pubkeys=TEST_PUBKEYS)
    # Withdrawn generation DB MUST ALREADY BE DELETED even though lab cleanup threw!
    assert not gen1_dir.exists()
    assert not (client.destination / REPORT).exists()
    monkeypatch.setattr(store, "_apply_pending_lab_cleanup", orig_apply)

    # Clean E2E sync on severity='withdrawn' notice exits cleanly with WITHDRAWN status (does not attempt activation!)
    sync_wd = _run_sync(client, "--only", "results")
    assert sync_wd.returncode == 0
    assert store.load_local_state(client.destination)["status"] == "WITHDRAWN"
    assert not (client.destination / REPORT).exists()
