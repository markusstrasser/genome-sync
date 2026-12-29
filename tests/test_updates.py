"""Release checks against synthetic, fully isolated B2 and credential services."""

import json
import shutil
import subprocess
from pathlib import Path

import duckdb
import pexpect
import pytest
import test_native_activation as _native
from test_native_activation import (
    ASSAY,
    DB,
    held,
    make_delivery,
    package,
    plan,
    remote,
    sync,
)
from test_sync_integration import _write_results_withdrawal

from genome_sync.journal import QUERIES
from genome_sync.reader import QueryRefused, Reader, verify
from genome_sync.storage import (
    BASE,
    HISTORY,
    SELECTOR,
    Refused,
    SnapshotStaleWithdrawn,
    encode,
    load,
    sha,
)

active = _native.active
delivery_bytes = _native.delivery_bytes
first_store = _native.first_store


@pytest.fixture
def configured(active, monkeypatch):
    client = active
    for key in ("HOME", "PATH", "FAKE_B2_ROOT", "XDG_CONFIG_HOME", "XDG_STATE_HOME"):
        monkeypatch.setenv(key, client.environment[key])
    client.config_file.parent.mkdir(parents=True)
    client.config_file.write_bytes(encode({
        "schema_version": "genome-sync-config/v4",
        "donor": client.donor,
        "destination": str(client.destination),
        "only": "results",
        "exclude": "",
    }))
    client.config_file.chmod(0o600)
    return client


def test_reader_checks_each_query_and_upgrades_before_sql(configured, delivery_bytes, tmp_path, monkeypatch):
    client = configured
    log = tmp_path / "downloads"
    monkeypatch.setenv("FAKE_B2_DOWNLOAD_LOG", str(log))
    with Reader(client.destination, ASSAY) as reader:
        before = reader.query("SELECT rule FROM snapshot_info")
        assert before == [{"rule": "pilot-3"}]
        assert before.freshness["first_query"] and before.freshness["mode"] == "current"
        assert "_currency.json" in log.read_text() and "stage_a/result.tsv" not in log.read_text()
        package(client, make_delivery(tmp_path / "next", rule="updated"), 2)
        with pytest.raises(QueryRefused):
            reader.query("SELECT no_such_function()")
        after = reader.query("SELECT rule FROM snapshot_info")
        assert after == [{"rule": "updated"}]
        [change] = after.freshness["changes"]
        assert change["release"]["generation"] == 2 and change["previous"]["generation"] == 1
        assert "stage_a/result.tsv" in log.read_text()
        assert log.read_text().count("_currency.json") >= 3
    with Reader(client.destination, ASSAY) as reader:
        assert reader.query("SELECT 1").freshness["changes"] == []
    # Internal query refresh still succeeds if B2 env keys happen to be exported in the shell.
    monkeypatch.setenv("B2_APPLICATION_KEY_ID", "exported-key")
    monkeypatch.setenv("B2_APPLICATION_KEY", "exported-secret")
    with Reader(client.destination, ASSAY) as reader:
        assert reader.query("SELECT rule FROM snapshot_info") == [{"rule": "updated"}]


def test_reader_refuses_invalid_update_even_after_disconnect(configured, delivery_bytes):
    client = configured
    package(client, delivery_bytes, 2, corrupt=True)
    with Reader(client.destination, ASSAY) as reader:
        with pytest.raises(SnapshotStaleWithdrawn, match="update not verified"):
            reader.query("SELECT 1")
        assert held(client.destination) == 1
        client.config_file.unlink()
        with pytest.raises(SnapshotStaleWithdrawn, match="update not verified"):
            reader.query("SELECT 1")
        package(client, delivery_bytes, 2)
        sync(client)
        assert reader.query("SELECT 1 AS ok") == [{"ok": 1}]
        assert reader._pins[ASSAY].manifest["generation"] == 2


def test_reader_never_downgrades_or_ignores_a_partial_listing(configured, delivery_bytes):
    client = configured
    package(client, delivery_bytes, 2)
    with Reader(client.destination, ASSAY) as reader:
        assert reader.query("SELECT 1 AS ok") == [{"ok": 1}]
        assert reader._pins[ASSAY].manifest["generation"] == 2
        package(client, delivery_bytes, 1)
        with pytest.raises(SnapshotStaleWithdrawn):
            reader.query("SELECT 1")
        shutil.rmtree(remote(client))
        with pytest.raises(SnapshotStaleWithdrawn):
            reader.query("SELECT 1")
        assert held(client.destination) == 2


def test_reader_offline_and_empty_host_keep_time_and_warning(configured, capsys, monkeypatch):
    client = configured
    query = "SELECT 1 WHERE false"
    with Reader(client.destination, ASSAY) as reader:
        previous = reader.query(query).freshness["checked_at"]
        assert previous
        shutil.rmtree(Path(client.environment["FAKE_B2_ROOT"]) / client.donor)
        for mode in ("hosted_copy_unavailable", "offline", "offline"):
            answer = reader.query(query)
            assert answer == []
            assert answer.freshness["mode"] == mode and answer.freshness["checked_at"] == previous
            warning = capsys.readouterr().err
            assert previous in warning and "Newer corrections may exist" in warning
            monkeypatch.setenv("FAKE_B2_EXTRA_ROWS", "break synthetic ls")


def test_report_and_guide_state_the_offline_rule_of_the_reader(configured, delivery_bytes, tmp_path, monkeypatch):
    from test_reader_evidence import report

    client, root, files = configured, configured.destination, report(tmp_path)
    package(client, delivery_bytes, 2, extra=files)
    sync(client)
    rule = ("Without a connection you may still use this copy if `genome-sync local verify . ASSAY` passes "
            "(it checks the results alone). "
            "Give the date of the last check and say that newer corrections may exist. "
            "Do not use it after a withdrawal notice, or while an update that genome-sync has already seen is not installed.")
    head = (root / "results/donor_report.txt").read_text().split("\n\n")[0]
    guide = (root / "START_HERE.md").read_text()
    assert head.count(rule) == guide.count(rule) == 1 and "sync fails" not in head
    assert guide.splitlines()[2].startswith("To read the report yourself, open results/donor_report.txt.")

    # A failed sync that showed nothing new allows an answer, with the date and the warning.
    with monkeypatch.context() as cut:
        cut.setitem(client.environment, "FAKE_B2_EXTRA_ROWS", "break synthetic ls")
        sync(client, fail="")
        freshness = cli_query(client, "SELECT 1")["freshness"]
        assert freshness["mode"] == "offline" and freshness["checked_at"] in freshness["warning"]
        assert "Newer corrections may exist" in freshness["warning"]
    # A declined update was seen. Without a connection it withholds every answer.
    package(client, delivery_bytes, 3, extra=files)
    declined = pexpect.spawn(str(client.command), ["--only", "results"], env=client.environment, encoding="utf-8", timeout=60)
    declined.expect("Apply this verified update?.*\\[Y/n\\]")
    declined.sendline("n")
    declined.expect("Report closed. Run genome-sync sync --only results.")
    assert declined.before is not None and "No files changed" not in declined.before
    declined.expect(pexpect.EOF)
    with pytest.raises(SnapshotStaleWithdrawn, match="update not verified"):
        verify(root, ASSAY)
    client.config_file.unlink()
    with Reader(root, ASSAY) as reader, pytest.raises(SnapshotStaleWithdrawn, match="update not verified"):
        reader.query("SELECT 1")


@pytest.mark.parametrize("cause", ["unread notice", "stopped transfer", "stopped by the reader"])
def test_an_open_update_closes_every_door_until_it_is_settled(configured, delivery_bytes, tmp_path, cause):
    from test_reader_evidence import report

    def local(*arguments):
        return subprocess.run(
            [client.command, "local", *map(str, arguments)],
            check=False,
            env=client.environment,
            text=True,
            capture_output=True,
        )

    client, root, files = configured, configured.destination, report(tmp_path)
    package(client, delivery_bytes, 2, extra=files)
    sync(client)
    current = (root / "results/donor_report.txt").read_bytes()
    if cause == "unread notice":
        _write_results_withdrawal(client, plan_sha256=plan(2))
        sync(client, fail="withdrawal control error", environment={**client.environment, "FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "_WITHDRAWN.json"})
    else:
        package(client, delivery_bytes, 3, extra=files)
    if cause == "stopped transfer":
        sync(client, fail="Download failed", environment={**client.environment, "FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "stage_a/result.tsv"})
    elif cause == "stopped by the reader":
        run = pexpect.spawn(str(client.command), ["--only", "results"], env=client.environment, encoding="utf-8", timeout=60)
        run.expect("Apply this verified update?.*\\[Y/n\\]")
        run.sendline("n")
        run.expect("Report closed. Run genome-sync sync --only results.")
        run.expect(pexpect.EOF)

    moved = tmp_path / "moved"
    shutil.copytree(root, moved)
    assert local("rebind", moved).returncode == 0
    for store in (root, moved):
        checked = local("verify", store, ASSAY)
        assert checked.returncode and "update not verified" in checked.stderr and not checked.stdout
        page = (store / "START_HERE.md").read_text()
        assert not (store / "results/donor_report.txt").exists()
        assert "](" not in page and "is not installed" in page and "genome-sync sync --only results" in page
    if cause != "unread notice":
        sync(client)
        assert (root / "results/donor_report.txt").read_bytes() != current
        assert "](results/donor_report.txt)" in (root / "START_HERE.md").read_text()
        assert local("verify", root, ASSAY).returncode == 0
    else:
        sync(client, fail="results package withdrawn")
        assert "Withdrawn results" in (root / "START_HERE.md").read_text()
        sync(client, fail="withdrawal control error", environment={**client.environment, "FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "_WITHDRAWN.json"})
        assert "do not rely on this package" in (root / "START_HERE.md").read_text()  # The reason stays.


@pytest.mark.parametrize("news", [False, True])
def test_a_question_that_settles_the_check_opens_the_doors_again(configured, delivery_bytes, tmp_path, news):
    from test_reader_evidence import report

    client, root, files = configured, configured.destination, report(tmp_path)
    package(client, delivery_bytes, 2, extra=files)
    sync(client)
    pages = [root / "results/donor_report.txt", root / "START_HERE.md"]
    before = [page.read_bytes() for page in pages]
    if news:
        name = "_WITHDRAWN.json"
        _write_results_withdrawal(client, plan_sha256=plan(9))  # It names another release.
    else:
        name = "_currency.json"
        path = remote(client) / name
        path.write_text(json.dumps(load(path), indent=1))
    sync(client, fail="withdrawal control error", environment={**client.environment, "FAKE_B2_FAIL_DOWNLOAD_SUFFIX": name})
    assert not pages[0].exists() and b"is not installed" in pages[1].read_bytes()
    cli_query(client, "SELECT 1")
    assert verify(root, ASSAY)["generation"] == 2 and b"[Manifest]" in pages[1].read_bytes()
    # A new notice always takes the report away. The next sync checks the release against it and writes the report again.
    assert pages[0].exists() is not news and (b"](results/donor_report.txt)" in pages[1].read_bytes()) is not news
    if news:
        sync(client)
    assert [page.read_bytes() for page in pages] == before


def test_reader_preserves_remote_withdrawal_after_deletion(configured):
    client = configured
    with Reader(client.destination, ASSAY) as reader:
        notice = _write_results_withdrawal(client, plan_sha256=plan(1))
        for offline in (False, True):
            if offline:
                shutil.rmtree(Path(client.environment["FAKE_B2_ROOT"]) / client.donor)
            with pytest.raises(SnapshotStaleWithdrawn, match=notice["reason"]):
                reader.query("SELECT 1")
            with pytest.raises(SnapshotStaleWithdrawn, match=notice["withdrawn_at"]):
                verify(client.destination, ASSAY)
            run = subprocess.run(
                [client.command, "query", str(client.destination), ASSAY],
                check=False,
                env=client.environment,
                input="SELECT 1",
                text=True,
                capture_output=True,
            )
            assert run.returncode and not run.stdout and notice["reason"] in run.stderr
            guide = (client.destination / "START_HERE.md").read_text()
            assert notice["reason"] in guide and "results/donor_report.txt" not in guide
        assert notice in load(client.destination / HISTORY)["withdrawals"].values()


def test_query_checks_report_and_delivers_unsigned_changes(active, delivery_bytes, tmp_path):
    from test_reader_evidence import changes_json, report
    from test_sync_integration import _plain

    root = active.destination
    db_sha = sha(delivery_bytes[0]["v6/genome.duckdb"])
    payload = changes_json(
        donor_id=active.donor,
        prev_gen=1,
        curr_gen=2,
        prev_plan=plan(1),
        curr_plan=plan(2),
        prev_db=db_sha,
        curr_db=db_sha,
        prev_at="2026-01-01T00:00:00Z",
        curr_at="2026-01-02T00:00:00Z",
        confirmations=[
            {
                "question": "CFTR/chr1:1:C:CAA",
                "gene": "CFTR",
                "before": {"ClinVar": "Pathogenic"},
                "after": {"ClinVar": "Benign"},
                "reason": None,
            }
        ],
    )
    with Reader(root, ASSAY) as reader:
        reader.query("SELECT 1")
        package(active, delivery_bytes, 2, extra=report(tmp_path) + [
            _plain("CHANGES.md", b"Updates"), _plain("changes.json", payload)])
        sync(active)
        record = load(root / SELECTOR)["active_results"][ASSAY]
        bundle = root / record["local_path"]
        freshness = reader.query("SELECT 1").freshness
        assert freshness["database_sha256"][ASSAY] == load(bundle / "v6/manifest.json")["database"]["sha256"]
        [change] = freshness["changes"]
        [update] = change["unsigned_confirmations"]
        assert update["gene"] == "CFTR" and update["after"]["ClinVar"] == "Benign"
        for name in ("CHANGES.md", "changes.json"):
            assert f"{record['local_path']}/{name}" in (root / "START_HERE.md").read_text()
            assert f"{record['local_path']}/{name}" in json.dumps(change)
        for path in (root / "results/donor_report.txt", bundle / "CHANGES.md", bundle / "changes.json"):
            raw = path.read_bytes()
            if path.name == "donor_report.txt":
                path.unlink()
            else:
                path.chmod(0o600)
                path.write_bytes(b"x" * len(raw))
            with pytest.raises(Refused):
                reader.query("SELECT 1")
            cli_query(active, "SELECT 1", success=False)
            path.write_bytes(raw)
        assert reader.query("SELECT 1 AS ok") == [{"ok": 1}]


def test_only_the_step_from_the_last_answer_gets_a_change_list(active, delivery_bytes, tmp_path):
    from test_reader_evidence import changes_json, report
    from test_sync_integration import _plain

    db_sha = sha(delivery_bytes[0]["v6/genome.duckdb"])

    def publish(number):
        folder = tmp_path / str(number)
        folder.mkdir()
        payload = changes_json(
            donor_id=active.donor,
            prev_gen=number - 1,
            curr_gen=number,
            prev_plan=plan(number - 1),
            curr_plan=plan(number),
            prev_db=db_sha,
            curr_db=db_sha,
            prev_at=f"2026-01-{number - 1:02d}T00:00:00Z",
            curr_at=f"2026-01-{number:02d}T00:00:00Z",
            confirmations=[
                {
                    "question": "CFTR/chr1:1:C:CAA",
                    "gene": "CFTR",
                    "before": {"ClinVar": "Pathogenic"},
                    "after": {"ClinVar": "Benign"},
                    "reason": None,
                }
            ],
        )
        package(active, delivery_bytes, number, extra=report(folder) + [
            _plain("CHANGES.md", b"Updates"), _plain("changes.json", payload)])
        sync(active)

    with Reader(active.destination, ASSAY) as reader:
        reader.query("SELECT 1")
        # The publisher compared release 3 with release 2, which this store never saw.
        publish(3)
        [skipped] = reader.query("SELECT 1").freshness["changes"]
        assert "unsigned_confirmations" not in skipped
        assert "1 to 3" in skipped["warning"] and "every earlier answer" in skipped["warning"]
        # Two syncs without a question between them. The files of release 4 are gone.
        publish(4)
        publish(5)
        lost, last = reader.query("SELECT 1").freshness["changes"]
        assert "3 to 4" in lost["warning"] and "unsigned_confirmations" not in lost
        assert last["unsigned_confirmations"] and "warning" not in last


def test_offline_query_cli_with_unknown_check_time(active):
    root = active.destination
    (root / BASE / QUERIES).unlink()
    run = subprocess.run(
        [active.command, "query", str(root), ASSAY],
        check=False,
        env=active.environment,
        input="SELECT 1 WHERE false",
        text=True,
        capture_output=True,
    )
    assert run.returncode == 0, run.stderr
    answer = json.loads(run.stdout)
    assert answer["rows"] == [] and answer["freshness"]["checked_at"] is None
    assert "unknown" in run.stderr and "Newer corrections may exist" in run.stderr


def test_local_verify_gives_the_date_of_the_last_check(active):
    root = active.destination
    checked = load(root / BASE / QUERIES)["checked_at"]
    for date in (checked, "unknown"):
        run = subprocess.run(
            [active.command, "local", "verify", str(root), ASSAY],
            check=False,
            env=active.environment,
            text=True,
            capture_output=True,
        )
        assert run.returncode == 0 and json.loads(run.stdout)["generation"] == 1
        assert run.stderr == f"offline. Last successful results check {date}. Newer corrections may exist.\n"
        (root / BASE / QUERIES).unlink(missing_ok=True)


def failed_transfer(client, delivery_bytes, generation=2):
    package(client, delivery_bytes, generation)
    sync(client, fail="Download failed", environment={
        **client.environment, "FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "stage_a/result.tsv",
    })
    assert held(client.destination) == 1


def test_failed_release_survives_older_listing(configured, delivery_bytes):
    failed_transfer(configured, delivery_bytes, 3)
    with Reader(configured.destination, ASSAY) as reader:
        for generation in (1, 2):
            package(configured, delivery_bytes, generation)
            with pytest.raises(SnapshotStaleWithdrawn):
                reader.query("SELECT 1")
        package(configured, delivery_bytes, 3, publication=4)
        with pytest.raises(SnapshotStaleWithdrawn):
            reader.query("SELECT 1")
        package(configured, delivery_bytes, 3)
        assert reader.query("SELECT 1 AS ok") == [{"ok": 1}]


@pytest.mark.parametrize("jobs", ["1", "4"])
def test_small_disk_stops_before_the_download_and_names_the_need(active, delivery_bytes, tmp_path, jobs):
    log, df = tmp_path / "downloads", Path(active.environment["PATH"].split(":")[0]) / "df"
    df.write_text("#!/bin/sh\nprintf 'Filesystem 1024-blocks Used Available Capacity Mounted\\ndisk 9 9 7 99%% /\\n'\n")
    df.chmod(0o755)
    package(active, delivery_bytes, 2, compress=True)
    output = sync(active, "--jobs", jobs, fail="Not enough free disk space. This sync needs ",
                  environment={**active.environment, "FAKE_B2_DOWNLOAD_LOG": str(log)})
    # Only the changed manifest needs encoded space. The database is reused.
    assert "and 7 KB is free." in output and "With --jobs 1 it needs less." not in output
    assert "result.tsv" not in log.read_text() and held(active.destination) == 1
    df.unlink()
    sync(active)
    assert verify(active.destination, ASSAY)["generation"] == 2


def test_older_check_cannot_clear_overlapping_update(configured, delivery_bytes, b2_pause, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    path, paused = b2_pause
    with Reader(configured.destination, ASSAY) as reader, ThreadPoolExecutor(1) as pool:
        monkeypatch.setenv("FAKE_B2_AFTER_LIST", path)
        first = pool.submit(reader.query, "SELECT 1")
        with paused():
            package(configured, delivery_bytes, 2)
            sync(configured, fail="could not capture", environment={
                **configured.environment, "FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "_COMPLETE.json",
            })
            package(configured, delivery_bytes, 1)
        with pytest.raises(SnapshotStaleWithdrawn):
            first.result(timeout=30)
        configured.config_file.unlink()
        with pytest.raises(SnapshotStaleWithdrawn):
            reader.query("SELECT 1")


def test_lost_cursor_does_not_forget_failed_release(active, delivery_bytes):
    failed_transfer(active, delivery_bytes)
    (active.destination / BASE / QUERIES).unlink()
    with Reader(active.destination, ASSAY) as reader, pytest.raises(SnapshotStaleWithdrawn):
        reader.query("SELECT 1")
    package(active, delivery_bytes, 1)
    sync(active, fail="unverified newer release")
    package(active, delivery_bytes, 2)
    sync(active)
    assert verify(active.destination, ASSAY)["generation"] == 2


def test_concurrent_query_cannot_relabel_buffered_rows(active, tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    sql = "SELECT rule FROM snapshot_info"
    with Reader(active.destination, ASSAY) as reader, ThreadPoolExecutor(1) as pool:
        first = reader.query(sql)
        assert first == [{"rule": "pilot-3"}]
        ready, resume = Event(), Event()
        select = reader._select

        def pause(*args):
            rows = select(*args)
            if not ready.is_set():
                ready.set()
                assert resume.wait(30)
            return rows

        monkeypatch.setattr(reader, "_select", pause)
        a = pool.submit(reader.query, sql)
        try:
            assert ready.wait(10)
            package(active, make_delivery(tmp_path / "next", rule="updated"), 2)
            sync(active)
            try:
                assert reader.query(sql) == [{"rule": "updated"}]
            except QueryRefused:
                pass  # Rejecting concurrent use of one connection is safe too.
        finally:
            resume.set()
        with pytest.raises(SnapshotStaleWithdrawn):
            a.result()
        assert reader.query(sql) == [{"rule": "updated"}]


def test_unchanged_recaptures_late_notice(configured, tmp_path, monkeypatch):
    notice = _write_results_withdrawal(configured)
    late = (remote(configured) / "_WITHDRAWN.json").rename(tmp_path / "late")
    monkeypatch.setenv("FAKE_B2_NOTICE_AFTER_LIST", str(late))
    with Reader(configured.destination, ASSAY) as reader, pytest.raises(SnapshotStaleWithdrawn):
        reader.query("SELECT 1")
    assert notice in load(configured.destination / HISTORY)["withdrawals"].values()


def test_unchanged_validates_shared_inventory(configured, delivery_bytes, tmp_path):
    from test_reader_evidence import report, sources
    from test_sync_integration import _encoded, _plain

    files = report(tmp_path)
    companion = [(_plain if path.endswith(".pdf") else _encoded)(path, value) for path, value in sources(files).items()]
    package(configured, delivery_bytes, 2, extra=files + companion)
    sync(configured)
    listed = next(remote(configured).parents[1].glob("sources/papers/*"))
    listed.with_name("a" * 64 + ".pdf").write_bytes(b"of an earlier release")
    with Reader(configured.destination, ASSAY) as reader:
        reader.query("SELECT 1")
        listed.unlink()
        with pytest.raises(SnapshotStaleWithdrawn):
            reader.query("SELECT 1")


def cli_query(client, sql, *, success=True):
    run = subprocess.run(
        [client.command, "query", str(client.destination), ASSAY],
        check=False,
        env=client.environment,
        input=sql,
        text=True,
        capture_output=True,
    )
    assert (run.returncode == 0) is success, run.stderr
    if success:
        return json.loads(run.stdout)
    assert not run.stdout and "withheld" in run.stderr


@pytest.mark.parametrize("denial", ["minimum", "interrupted"])
def test_fresh_cli_recovers_invalidated_release(configured, delivery_bytes, denial):
    cli_query(configured, "SELECT 1")
    if denial == "minimum":
        package(configured, delivery_bytes, 1, currency={"minimum_generation": 2})
        sync(configured, fail="below minimum")
        package(configured, delivery_bytes, 2, currency={"minimum_generation": 2})
    else:
        selector = configured.destination / SELECTOR
        before = selector.read_bytes()
        package(configured, delivery_bytes, 2)
        sync(configured)
        selector.write_bytes(before)  # Durable reservation, interrupted selector swap.
    with pytest.raises(Refused):
        verify(configured.destination, ASSAY)
    answer = cli_query(configured, "SELECT 1 AS ok")
    assert answer["rows"] == [{"ok": 1}]
    if denial == "minimum":
        assert {"assay": ASSAY, "minimum_generation": 2} in answer["freshness"]["changes"]
    assert verify(configured.destination, ASSAY)["generation"] == 2


def test_cli_json_failure_preserves_changes(active, delivery_bytes):
    cli_query(active, "SELECT 1")
    package(active, delivery_bytes, 2)
    sync(active)
    cli_query(active, "SELECT 0.0/0.0 AS x", success=False)
    [change] = cli_query(active, "SELECT 1")["freshness"]["changes"]
    assert change["release"]["generation"] == 2


def test_changes_include_intervening_releases(active, delivery_bytes):
    with Reader(active.destination, ASSAY) as reader:
        reader.query("SELECT 1")
        for generation in (2, 3):
            package(active, delivery_bytes, generation)
            sync(active)
        changes = reader.query("SELECT 1").freshness["changes"]
        assert [(c["previous"]["generation"], c["release"]["generation"]) for c in changes] == [(1, 2), (2, 3)]
        assert not reader.query("SELECT 1").freshness["changes"]


def test_failed_preflight_cannot_be_erased_by_old_release(configured, delivery_bytes):
    package(configured, delivery_bytes, 2, corrupt=True)
    sync(configured, fail="inner inventory")
    package(configured, delivery_bytes, 1)
    with Reader(configured.destination, ASSAY) as reader, pytest.raises(SnapshotStaleWithdrawn):
        reader.query("SELECT 1")
    package(configured, delivery_bytes, 2)
    sync(configured)
    assert verify(configured.destination, ASSAY)["generation"] == 2


def test_damaged_cursor_preserves_new_negative_controls(active):
    (active.destination / BASE / QUERIES).write_bytes(encode({}))
    notice = _write_results_withdrawal(active)
    sync(active, fail="invalid query state")
    assert notice in load(active.destination / HISTORY)["withdrawals"].values()


@pytest.mark.parametrize("failure", ["transfer", "manifest"])
def test_unverified_newest_completion_blocks_intermediate_release(active, delivery_bytes, failure):
    if failure == "manifest":
        failed_transfer(active, delivery_bytes)
        package(active, delivery_bytes, 3, corrupt=True)
        sync(active, fail="could not capture", environment={
            **active.environment, "FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "v6/manifest.json",
        })
    else:
        # Generation 3 passes full assay/inventory/binding preflight, then fails during transfer.
        failed_transfer(active, delivery_bytes, generation=3)
    # A later timestamp cannot override a higher validated signed generation.
    package(active, delivery_bytes, 2, day=4 if failure == "transfer" else 2)
    sync(active, fail="unverified newer release")
    package(active, delivery_bytes, 3)
    sync(active)
    assert verify(active.destination, ASSAY)["generation"] == 3


@pytest.mark.parametrize("cause", ["interrupted", "deleting"])
def test_check_that_shows_nothing_new_keeps_the_offline_copy(configured, monkeypatch, cause):
    client = configured
    with Reader(client.destination, ASSAY) as reader:
        checked = reader.query("SELECT 1").freshness["checked_at"]
        if cause == "interrupted":
            monkeypatch.setenv("FAKE_B2_FAIL_DOWNLOAD_SUFFIX", "_COMPLETE.json")
        else:
            (remote(client) / "_COMPLETE.json").unlink()
        with pytest.raises(SnapshotStaleWithdrawn, match="update not verified"):
            reader.query("SELECT 1")
        shutil.rmtree(Path(client.environment["FAKE_B2_ROOT"]) / client.donor)
        answer = reader.query("SELECT 1 AS ok")
        assert answer == [{"ok": 1}]
        assert answer.freshness["mode"] == "hosted_copy_unavailable"
        assert answer.freshness["checked_at"] == checked and answer.freshness["warning"]


def test_unread_notice_still_blocks_after_deletion(configured, monkeypatch):
    client = configured
    with Reader(client.destination, ASSAY) as reader:
        reader.query("SELECT 1")
        _write_results_withdrawal(client, plan_sha256=plan(1))
        monkeypatch.setenv("FAKE_B2_FAIL_DOWNLOAD_SUFFIX", "_WITHDRAWN.json")
        for _ in range(2):
            with pytest.raises(SnapshotStaleWithdrawn, match="update not verified"):
                reader.query("SELECT 1")
            shutil.rmtree(Path(client.environment["FAKE_B2_ROOT"]) / client.donor, ignore_errors=True)


def test_update_resumes_after_a_copy_was_killed(active, delivery_bytes):
    failed_transfer(active, delivery_bytes)
    install = load(active.destination / BASE / ASSAY / "candidate.json")["install_id"]
    folder = active.destination / "results" / ASSAY / install / "stage_a"
    folder.mkdir(parents=True, exist_ok=True)
    partial = folder / (".genome-temp-" + "a" * 32)
    partial.write_bytes(b"half a file")  # SIGKILL before the rename.
    foreign = folder / ".genome-temp-notes"
    foreign.write_bytes(b"unrelated")
    sync(active, fail="bundle membership")
    assert foreign.read_bytes() == b"unrelated"
    foreign.unlink()
    sync(active)
    assert verify(active.destination, ASSAY)["generation"] == 2
    assert not partial.exists()


def test_every_open_reader_hears_of_a_new_release(active, tmp_path):
    sql = "SELECT rule FROM snapshot_info"
    with Reader(active.destination, ASSAY) as one, Reader(active.destination, ASSAY) as two:
        assert one.query(sql) == [{"rule": "pilot-3"}]
        package(active, make_delivery(tmp_path / "next", rule="updated"), 2)
        sync(active)
        for reader in (one, two):
            answer = reader.query(sql)
            assert answer == [{"rule": "updated"}]
            [change] = answer.freshness["changes"]
            assert (change["previous"]["generation"], change["release"]["generation"]) == (1, 2)
            assert not reader.query(sql).freshness["changes"]


def test_signed_caveat_travels_with_every_dose(active, delivery_bytes, tmp_path):
    warning = "Copy count not settled."
    with Reader(active.destination, ASSAY) as reader:
        assert reader.query("SELECT val FROM claims").freshness["caveats"] == []
        package(active, make_delivery(tmp_path / "next", caveat=warning), 2)
        sync(active)
        signed = {"assay": ASSAY, "claim_id": "gene/GENE", "caveat": warning}
        for sql, parameters in (
            ("SELECT val FROM claims WHERE claim_id='gene/GENE'", None),
            ("SELECT val FROM claims WHERE claim_id=?", ["gene/GENE"]),
            ("SELECT ARRAY(SELECT struct_pack(*COLUMNS(*)) FROM (SELECT claim_id, val FROM claims)) AS a", None),
        ):
            found = reader.query(sql, parameters).freshness["caveats"]
            assert found[0] == signed and found[1]["claim_id"] is None
        [omitted] = reader.query("SELECT val FROM claims").freshness["caveats"]
        assert omitted["claim_id"] is None and "did not select" in omitted["caveat"]
        rows = reader.query("SELECT claim_id, val, caveat FROM claims")
        assert rows == [{"claim_id": "gene/GENE", "val": 7, "caveat": warning}]
        assert rows.freshness["caveats"] == [signed]
    answer = cli_query(active, "SELECT val FROM claims WHERE claim_id='gene/GENE'")
    assert answer["freshness"]["caveats"][0] == signed


def test_release_without_the_caveat_column_is_refused(active, tmp_path):
    objects, manifest, target = make_delivery(tmp_path / "next")
    path = tmp_path / "next" / DB
    with duckdb.connect(str(path)) as db:
        db.execute(
            "DROP VIEW claims; ALTER TABLE _internal_claims DROP caveat; "
            "CREATE VIEW claims AS SELECT * FROM _internal_claims"
        )
    objects["v6/" + DB] = path.read_bytes()
    package(active, (objects, manifest, target), 2)
    sync(active)
    with pytest.raises(Refused, match="missing signed caveats"):
        Reader(active.destination, ASSAY)


def test_late_unread_notice_blocks_offline(configured, tmp_path, monkeypatch):
    _write_results_withdrawal(configured)
    late = (remote(configured) / "_WITHDRAWN.json").rename(tmp_path / "late")
    monkeypatch.setenv("FAKE_B2_NOTICE_AFTER_LIST", str(late))
    monkeypatch.setenv("FAKE_B2_FAIL_DOWNLOAD_SUFFIX", "_WITHDRAWN.json")
    with Reader(configured.destination, ASSAY) as reader:
        with pytest.raises(SnapshotStaleWithdrawn):
            reader.query("SELECT 1")
        configured.config_file.unlink()
        with pytest.raises(SnapshotStaleWithdrawn):
            reader.query("SELECT val FROM claims")


@pytest.mark.parametrize("filename", ["_WITHDRAWN.json", "_currency.json"])
def test_old_listing_cannot_clear_unread_control(configured, filename, monkeypatch):
    _write_results_withdrawal(configured, plan_sha256=plan(9))
    sync(configured)
    path = remote(configured) / filename
    old = path.read_bytes()
    if filename == "_currency.json":
        path.write_bytes(encode(dict(load(path), minimum_generation=2)))
    else:
        _write_results_withdrawal(configured)
    new = path.read_bytes()
    with Reader(configured.destination, ASSAY) as reader:
        with monkeypatch.context() as patch:
            patch.setenv("FAKE_B2_FAIL_DOWNLOAD_SUFFIX", filename)
            with pytest.raises(SnapshotStaleWithdrawn):
                reader.query("SELECT 1")
        path.write_bytes(old)
        with pytest.raises(SnapshotStaleWithdrawn):
            reader.query("SELECT val FROM claims")
        path.write_bytes(new)
        with pytest.raises(SnapshotStaleWithdrawn):
            reader.query("SELECT val FROM claims")


def test_unread_marker_survives_older_listing(configured, delivery_bytes):
    package(configured, delivery_bytes, 2)
    sync(configured, fail="could not capture", environment={
        **configured.environment, "FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "_COMPLETE.json",
    })
    package(configured, delivery_bytes, 1)
    with Reader(configured.destination, ASSAY) as reader:
        with pytest.raises(SnapshotStaleWithdrawn):
            reader.query("SELECT 1")
        package(configured, delivery_bytes, 2)
        assert reader.query("SELECT 1 AS ok") == [{"ok": 1}]


def test_partial_listing_on_transport_error(configured, monkeypatch):
    _write_results_withdrawal(configured)
    monkeypatch.setenv("FAKE_B2_PARTIAL", "1")
    with Reader(configured.destination, ASSAY) as reader:
        with pytest.raises(SnapshotStaleWithdrawn):
            reader.query("SELECT 1")
        configured.config_file.unlink()
        with pytest.raises(SnapshotStaleWithdrawn):
            reader.query("SELECT 1")


def test_stalled_listing_after_clock_repeats(active, tmp_path):
    from genome_sync import updates
    from genome_sync.journal import Journal

    store = Journal(active.destination, active.donor)
    slow, fast = tmp_path / "slow", tmp_path / "fast"
    state = load(store.base / QUERIES)
    for work in (slow, fast):
        work.mkdir()
        updates.start(store, work)
        (work / "remote.json").write_bytes(encode([
            {"fileName": k, "contentSha1": v} for k, v in state["controls"].items()
        ]))
    updates.begin(store, fast)
    with store.visibility(True):
        updates.checked(store, load(store.base / QUERIES))
    path = store.base / QUERIES
    path.write_bytes(encode(dict(load(path), checked_at=state["checked_at"])))
    updates.begin(store, slow)
    with pytest.raises(Refused, match="overlapping"):
        updates.resolved(store, slow, {}, {})


@pytest.mark.parametrize("failure, mode", [
    ("store", "unlock_credential_store"), ("denied", "access_denied_contact_operator"),
    ("connection", "access_check_failed_retry"),
])
def test_unattended_refresh_preserves_access_failure(configured, failure, mode):
    root = configured.destination
    with Reader(root, ASSAY) as reader:
        checked = reader.query("SELECT 1").freshness["checked_at"]
        tools = Path(configured.environment["PATH"].split(":")[0])
        stub = tools / ("uv" if failure == "store" else "uvx")
        reason = "unauthorized" if failure == "denied" else "connection failed"
        stub.unlink()
        stub.write_text(f"#!/bin/sh\necho '{reason}' >&2\nexit 1\n")
        stub.chmod(0o755)
        info = reader.query("SELECT 1").freshness
        assert info["mode"] == mode and info["checked_at"] == checked
        assert mode.replace("_", " ") in info["warning"]
