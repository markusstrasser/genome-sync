"""Exercise unified genome.duckdb, report-items/v2, DuckDB optimizer guards, and signed-table enforcement."""

import os
from typing import Any

import duckdb
import pytest
from test_native_activation import (
    ASSAY,
    DB,
    EMPTY,
    held,
    make_delivery,
    package,
    recalls,
    sync,
)
from test_sync_integration import _encoded, _manifest, _plain

from genome_sync.assets import _report_items, validate_assets
from genome_sync.changes import CHANGES_SCHEMA_VERSION, SIGNED_CHANGE_KINDS
from genome_sync.reader import Reader, _connect_readonly, _session_db, verify
from genome_sync.storage import (
    SELECTOR,
    Refused,
    SnapshotStaleWithdrawn,
    decode,
    encode,
    sha,
)

# Two questions that DuckDB 2.0.1 answers with 0 and with 20, 20 unless two of its steps are off. They need stored tables.
FAULTS = {
    """SELECT CASE WHEN sum(x) >= 1 THEN 1 ELSE 0 END AS answer
       FROM (SELECT l.k, l.x FROM {0}left_side l LEFT JOIN {0}right_side r ON r.k = l.k AND r.tag IN ('b', 'c'))""": [1],
    """SELECT e1.o AS answer FROM {0}link JOIN {0}ends e1 ON a = e1.k JOIN {0}ends e2 ON b = e2.k
       UNION ALL SELECT e2.o FROM {0}link JOIN {0}ends e1 ON a = e1.k JOIN {0}ends e2 ON b = e2.k""": [10, 20],
}


def fault_answers(ask, prefix=""):
    return [sorted(row["answer"] for row in ask(sql.format(prefix))) for sql in FAULTS]


def report_items(index_digest, assays=(ASSAY,), *, extra=(), **index_changes):
    """The typed report-items/v2 document of a report written beside the evidence index with INDEX_DIGEST."""
    index = {"evidence_basis": "unsigned", "id": "index", "kind": "index", "status": "value",
             "terms": {"file": "agent_index.json", "sha256": index_digest}} | index_changes
    return encode({
        "assays": sorted(assays),
        "layout_sha256": sha(b"layout"),
        "paragraphs": [
            {"items": [{"id": "finding", "kind": "finding", "members": list(extra)}], "section": "findings"},
            {"items": [index, {"id": "note", "kind": "note"}], "section": "evidence_index"},
        ],
        "schema_version": "report-items/v2",
    }, wire=True)


def bind_report(files, assays=(ASSAY,)):
    """Write the report and its typed items beside the current agent_index.json in FILES."""
    digest = sha(files["agent_index.json"])
    files["donor_report.txt"] = f"Evidence index · agent_index.json · unsigned · SHA-256 {digest}\n".encode()
    files["report_items.json"] = report_items(digest, assays)


def changes_json(
    *,
    donor_id="tester",
    prev_gen: int,
    prev_plan: str,
    prev_db: str,
    curr_gen: int,
    curr_plan: str,
    curr_db: str,
    confirmations=(),
    rows=(),
    compared=None,
    prev_at="2026-01-01T00:00:00Z",
    curr_at="2026-01-02T00:00:00Z",
) -> bytes:
    """Build canonical `donor-changes/v1` sidecar bytes."""
    norm_rows = list(rows)
    norm_confs = sorted(confirmations, key=lambda item: item["question"])
    scope = compared or ("signed_and_confirmations" if norm_confs else "signed_only")
    counts = {
        "confirmation": len(norm_confs),
        **{kind: sum(1 for row in norm_rows if row["change"] == kind) for kind in SIGNED_CHANGE_KINDS},
        "same_answer": 1,
        "unanswered_in_both": 0,
    }
    doc = {
        "schema_version": CHANGES_SCHEMA_VERSION,
        "donor_id": donor_id,
        "previous": {
            "generation": prev_gen,
            "plan_sha256": prev_plan,
            "genome_duckdb_sha256": prev_db,
            "published_at": prev_at,
        },
        "current": {
            "generation": curr_gen,
            "plan_sha256": curr_plan,
            "genome_duckdb_sha256": curr_db,
            "published_at": curr_at,
        },
        "compared": scope,
        "counts": counts,
        "rows": norm_rows,
        "confirmations": norm_confs,
    }
    return encode(doc, wire=True)


def report(tmp_path, *, defect="", withdrawals: dict[str, Any] = EMPTY, assays=(ASSAY,)):
    """Build the report & agent-index/4 sidecars (without legacy donor.duckdb)."""
    ledger = {
        "as_of": withdrawals["as_of"],
        "withdrawal_epoch": 7,
        "corrections": [],
        "entries": [{"target": k, "reason": v} for k, v in sorted(withdrawals["entries"].items())],
    }
    journal = sha(encode(ledger, wire=True))
    files: dict[str, bytes] = {}
    if defect in ("missing", "digest"):
        files["survey_ranker_profile.json"] = b'{"schema": "genome-engine/survey-ranker-profile/1", "terms": []}\n'
    index = encode(
        {
            "schema": "genome-engine/agent-index/3" if defect == "old" else "genome-engine/agent-index/4",
            "assays": sorted(assays),
            "context": {"manifest_sha256": sha(b"ingest")},
            "can_escalate_current_run": False,
            "store_sha256": sha(b"other" if defect == "store" else b"store"),
            "k_ref_sha256": sha(b"reference"),
            "journal_sha256": journal,
            "as_of": ledger["as_of"],
            "files": {name: sha(data) for name, data in files.items()},
            "tables": {},
        }
    )
    files.update({name: b"{}" for name in ("claim_manifest.json", "claim_manifest.sig.json")})
    files["agent_index.json"] = index
    bind_report(files, assays)
    if defect == "index":
        files["report_items.json"] = report_items(sha(b"another"), assays)
    if defect == "items_missing":
        del files["report_items.json"]
    if defect == "items_assay":
        files["report_items.json"] = report_items(sha(index), ["other_assay"])
    if defect == "items_legacy":
        files["report_items.json"] = report_items(sha(index), assays, extra=[{"id": "old", "kind": "legacy", "text": "prose"}])
    if defect == "missing":
        del files["survey_ranker_profile.json"]
    if defect == "digest":
        files["survey_ranker_profile.json"] = b"[]"
    return [_plain(name, data) for name, data in files.items()]


def test_free_questions_avoid_the_two_faults_of_duckdb(fake_genome_sync, tmp_path):
    """Behavioral test (H9/H10): every genome-sync DuckDB connection enforces disabled_optimizers and avoids both bugs."""
    client = fake_genome_sync
    fixture = make_delivery(tmp_path / "kernel")
    package(client, fixture, 1, extra=report(tmp_path))
    sync(client)
    db_path = tmp_path / "kernel" / DB

    # 1. Reader (ATTACH + _session_db) avoids both faults and enforces disabled_optimizers.
    with Reader(client.destination, ASSAY) as reader:
        assert fault_answers(reader.query) == list(FAULTS.values())
        setting = reader.query("SELECT current_setting('disabled_optimizers') AS opt")[0]["opt"]
        assert "statistics_propagation" in setting and "common_subplan" in setting

    # 2. _connect_readonly avoids both faults and enforces disabled_optimizers.
    with _connect_readonly(db_path) as db:
        assert fault_answers(lambda sql: [{"answer": v} for v, in db.execute(sql).fetchall()]) == list(FAULTS.values())

    # 3. _session_db with ATTACH avoids both faults.
    with _session_db(tmp_path, []) as db:
        db.execute("ATTACH ? AS g (TYPE DUCKDB, READ_ONLY)", [str(db_path)])
        assert fault_answers(
            lambda sql: [{"answer": v} for v, in db.execute(sql).fetchall()], prefix="g.main.",
        ) == list(FAULTS.values())

    # 4. Positive control: raw unguarded DuckDB 2.0.1 exhibits both faults without disabled_optimizers.
    with duckdb.connect(str(db_path), read_only=True) as db:
        assert fault_answers(lambda sql: [{"answer": value} for value, in db.execute(sql).fetchall()]) == [[0], [20, 20]]


def test_database_change_during_select_delivers_no_buffered_rows(fake_genome_sync, tmp_path):
    client = fake_genome_sync
    fixture = make_delivery(tmp_path / "kernel")
    package(client, fixture, 1, extra=report(tmp_path))
    sync(client)
    second = tmp_path / "second"
    second.mkdir()
    objects, manifest, target = fixture
    ledger = recalls(fixture)
    package(client, (objects, dict(manifest, withdrawals=ledger), target), 2,
            currency={"withdrawals": ledger}, extra=report(second, withdrawals=ledger))
    with Reader(client.destination, ASSAY) as old:
        seen, rows = [], []

        def correct(depth):
            sync(client)
            seen.append(depth)
            return depth

        old._db.create_function("correct", correct, ["INTEGER"], "INTEGER", side_effects=True)
        with pytest.raises(SnapshotStaleWithdrawn, match="withdrawn pin"):
            rows.extend(old.query("SELECT correct(depth) AS depth FROM observations"))
        assert seen == [12] and rows == []
    with Reader(client.destination, ASSAY) as current:
        assert current.query("SELECT depth FROM observations") == [{"depth": 12}]


def test_database_query_requires_a_current_lease(fake_genome_sync, tmp_path):
    client, root = fake_genome_sync, fake_genome_sync.destination
    fixture = make_delivery(tmp_path / "kernel")
    package(client, fixture, 1, extra=report(tmp_path))
    sync(client)
    with Reader(root, ASSAY) as reader:
        assert reader.query("SELECT depth FROM observations") == [{"depth": 12}]
        path = reader._pins[ASSAY].folder / DB
        data = path.read_bytes()
        path.chmod(0o600)
        path.write_bytes(data[:-1] + bytes([data[-1] ^ 1]))
        with pytest.raises(Refused):
            reader.query("SELECT depth FROM observations")
        path.write_bytes(data)
        package(client, fixture, 2, currency={"withdrawals": recalls(fixture)})
        sync(client, fail="withdrawals")
        with pytest.raises(SnapshotStaleWithdrawn):
            reader.query("SELECT depth FROM observations")


def test_packed_queries_check_one_snapshot_before_and_after(fake_genome_sync, tmp_path, monkeypatch):
    from genome_sync import activation as act_module

    client = fake_genome_sync
    package(client, make_delivery(tmp_path / "kernel"), 1, extra=report(tmp_path))
    sync(client)
    queries = {
        "fields": "SELECT column_name FROM information_schema.columns WHERE table_name = 'observations' ORDER BY ordinal_position",
        "measurements": "SELECT depth FROM observations",
        "missing": "SELECT depth FROM observations WHERE FALSE",
        "ordered": "SELECT n FROM range(20_000) AS t(n) ORDER BY n DESC",
        "nullable": "SELECT depth, NULL AS q FROM observations",
    }
    packed = "SELECT " + ", ".join(
        f"ARRAY(SELECT struct_pack(*COLUMNS(*)) FROM ({sql})) AS {name}" for name, sql in queries.items()
    )
    with Reader(client.destination, ASSAY) as reader:
        checks = []
        orig_check = act_module.check

        def checked(*args):
            checks.append(args[0])
            return orig_check(*args)

        monkeypatch.setattr(act_module, "check", checked)
        expected = {name: reader.query(sql) for name, sql in queries.items()}
        assert expected["ordered"][0] == {"n": 19_999}
        assert expected["fields"] == [{"column_name": "depth"}, {"column_name": "evidence_tier"}]
        assert expected["missing"] == []
        assert expected["nullable"] == [{"depth": 12, "q": None}]
        path = reader._pins[ASSAY].folder / DB
        assert sum(p == path for p in checks) == 10
        checks.clear()
        assert reader.query(packed) == [expected]
        assert sum(p == path for p in checks) == 2

        data, stamp = path.read_bytes(), path.stat().st_mtime_ns
        path.chmod(0o600)

        def damage(value):
            path.write_bytes(data[:-1] + bytes([data[-1] ^ 1]))
            os.utime(path, ns=(stamp, stamp))
            return value

        reader._db.create_function("damage", damage, ["INTEGER"], "INTEGER", side_effects=True)
        delivered = []
        with pytest.raises(Refused, match="SHA-256"):
            delivered.extend(reader.query(packed + ", (SELECT damage(depth) FROM observations) AS changed"))
        assert delivered == []
        with pytest.raises(Refused, match="SHA-256"):
            reader.query(packed)
        path.write_bytes(data)
        os.utime(path, ns=(stamp, stamp))
        assert reader.query(packed) == [expected]


@pytest.mark.parametrize(
    "defect,reason",
    [
        ("old", "report generation mismatch"),
        ("store", "report generation mismatch"),
        ("index", "report index mismatch"),
        ("items_missing", "incomplete report"),
        ("items_assay", "report items of another assay"),
        ("items_legacy", "legacy report items"),
        ("missing", "report membership mismatch"),
        ("digest", "report file mismatch"),
    ],
)
def test_mixed_report_cannot_replace_the_previous_generation(fake_genome_sync, tmp_path, defect, reason):
    client = fake_genome_sync
    fixture = make_delivery(tmp_path / "kernel")
    package(client, fixture, 1)
    sync(client)
    package(client, fixture, 2, extra=report(tmp_path, defect=defect))
    sync(client, fail=reason)
    assert held(client.destination) == 1


def _changed(doc, path, value):
    """A copy of DOC with VALUE at PATH (keys and list indexes); a value of KeyError removes the key."""
    doc = decode(encode(doc, wire=True))
    *parents, last = path
    node = doc
    for step in parents:
        node = node[step]
    if value is KeyError:
        del node[last]
    else:
        node[last] = value
    return doc


INDEX = sha(b"index")
GOOD_ITEMS = decode(report_items(INDEX, [ASSAY]))
LEGACY = {"id": "old", "kind": "legacy", "text": "prose"}
FINDING, EVIDENCE = ("paragraphs", 0, "items"), ("paragraphs", 1, "items")


@pytest.mark.parametrize("doc,reason", [
    (b"not json", "invalid JSON"),
    (b'{\n  "schema_version": "report-items/v2"\n}', "noncanonical report items"),
    ([], "invalid report items"),
    (_changed(GOOD_ITEMS, ("schema_version",), "report-items/v1"), "invalid report items"),
    (_changed(GOOD_ITEMS, ("paragraphs",), KeyError), "invalid report items"),
    (_changed(GOOD_ITEMS, ("paragraphs", 1, "items"), {}), "invalid report items"),
    (_changed(GOOD_ITEMS, ("paragraphs", 1, "section"), None), "invalid report items"),
    (_changed(GOOD_ITEMS, ("assays",), ["other"]), "report items of another assay"),
    (_changed(GOOD_ITEMS, ("assays",), KeyError), "report items of another assay"),
    (_changed(GOOD_ITEMS, (*FINDING, 0, "members"), [{"members": [LEGACY]}]), "legacy report items"),
    (_changed(GOOD_ITEMS, (*FINDING, 0), LEGACY), "legacy report items"),
    (_changed(GOOD_ITEMS, ("paragraphs", 1, "section"), "findings"), "report index mismatch"),
    (_changed(GOOD_ITEMS, ("paragraphs", 0, "section"), "evidence_index"), "report index mismatch"),
    (_changed(GOOD_ITEMS, (*EVIDENCE, 1), GOOD_ITEMS["paragraphs"][1]["items"][0]), "report index mismatch"),
    (_changed(GOOD_ITEMS, (*EVIDENCE, 0, "status"), "refused"), "report index mismatch"),
    (_changed(GOOD_ITEMS, (*EVIDENCE, 0, "evidence_basis"), "signed"), "report index mismatch"),
    (_changed(GOOD_ITEMS, (*EVIDENCE, 0, "terms", "file"), "genome.duckdb"), "report index mismatch"),
    (_changed(GOOD_ITEMS, (*EVIDENCE, 0, "terms", "sha256"), sha(b"another")), "report index mismatch"),
    (_changed(GOOD_ITEMS, (*EVIDENCE, 0, "terms", "extra"), "x"), "report index mismatch"),
], ids=["bytes", "noncanonical", "list", "schema", "no-paragraphs", "items-object", "no-section", "other-assay",
        "no-assays", "nested-legacy", "legacy", "no-index", "two-index-sections", "two-index-items", "refused-index",
        "signed-index", "other-file", "other-digest", "extra-term"])
def test_report_items_bind_assays_and_evidence_index(doc, reason):
    _report_items(encode(GOOD_ITEMS, wire=True), [ASSAY], INDEX)
    with pytest.raises(Refused, match=reason):
        _report_items(doc if isinstance(doc, bytes) else encode(doc, wire=True), [ASSAY], INDEX)


def test_report_prose_is_never_searched(fake_genome_sync, tmp_path):
    """The typed items bind the index. Report text naming another index (or none) is pinned bytes only."""
    client = fake_genome_sync
    fixture = make_delivery(tmp_path / "kernel")
    files = {entry["path"]: data for entry, data in report(tmp_path)}
    files["donor_report.txt"] = f"Evidence index · agent_index.json · unsigned · SHA-256 {sha(b'another')}\n".encode()
    package(client, fixture, 1, extra=[_plain(name, data) for name, data in files.items()])
    sync(client)
    assert verify(client.destination, ASSAY)["generation"] == 1


def test_database_sample_must_belong_to_this_sample(fake_genome_sync, tmp_path):
    client = fake_genome_sync
    package(client, make_delivery(tmp_path / "kernel", sample_defect="sample"), 1, extra=report(tmp_path))
    sync(client)
    with pytest.raises(Refused, match="catalog sample mismatch"):
        Reader(client.destination, ASSAY)


PAPER = f"sources/papers/{sha(b'pdf')}.pdf"
DOC = f"sources/documents/{sha(b'doc')}/d.txt"


def sources(files):
    report_hash = next(entry["sha256"] for entry, _ in files if entry["path"] == "donor_report.txt")
    table = (
        "identifier\ttitle\tlink\tjoin_kind\tjoin_key\tsupports\tlocal_file\tsha256\tcheck\twarning\tinput_sha256\n"
        f"donor_report.txt\treport\tdonor_report.txt\treport\t{report_hash}\treading list\tabsent\t\tabsent\t\t{report_hash}\n"
        f"PMID:1\tarticle\thttps://example.org\tclaim_id\t1\tcontext\t{PAPER}\t{sha(b'pdf')}\tpaper\t\t\n"
        f"PMID:1\tarticle\thttps://example.org\tclaim_id\t2\tcontext\t{PAPER}\t{sha(b'pdf')}\tpaper\t\t\n"
        f"guide\tdoc\t../../../{DOC}\ttable\tx\tdoc\t{DOC}\t{sha(b'doc')}\tdocument\t\t{sha(b'doc')}\n"
        "PMID:2\tother\thttps://example.org\ttable\ty\tcontext\tabsent\t\tabsent\t\t\n"
    )
    return {
        "sources.tsv": table.encode(),
        "missing.txt": b"PMID:2\n",
        PAPER: b"pdf",
        DOC: b"doc",
    }


def test_sources_sync_with_report_and_reject_unrelated_reading_list(fake_genome_sync, tmp_path):
    client = fake_genome_sync
    fixture = make_delivery(tmp_path / "kernel")
    files = report(tmp_path)
    companions = sources(files)
    package(client, fixture, 1, extra=files + [_encoded(k, v) for k, v in companions.items()])
    sync(client)
    root = client.destination
    bundle = root / _manifest(client)["active_results"][ASSAY]["local_path"]
    for key, content in companions.items():
        base = root if key.startswith("sources/") else bundle
        assert (base / key).read_bytes() == content
    assert not (bundle / "sources").exists()
    with Reader(root, ASSAY) as reader:
        assert reader.query("SELECT depth FROM observations") == [{"depth": 12}]

    original = (root / SELECTOR).read_bytes()
    grafted = _manifest(client)
    extra = f"sources/documents/{sha(b'doc')}/another.txt"
    grafted["files"][extra] = grafted["files"][DOC]
    grafted["file_count"] += 1
    (root / SELECTOR).write_bytes(encode(grafted))
    with pytest.raises(Refused, match="shared sources outside active inventories"):
        verify(root, ASSAY)
    (root / SELECTOR).write_bytes(original)

    (root / PAPER).chmod(0o600)
    (root / PAPER).write_bytes(b"bad")
    with pytest.raises(Refused, match="SHA-256 mismatch"):
        verify(root, ASSAY)
    (root / PAPER).write_bytes(companions[PAPER])
    assert verify(root, ASSAY)["generation"] == 1

    companions["sources.tsv"] = companions["sources.tsv"].replace(
        sha((bundle / "donor_report.txt").read_bytes()).encode(), sha(b"other").encode()
    )
    package(client, fixture, 2, extra=files + [_encoded(k, v) for k, v in companions.items()])
    sync(client, fail="sources report mismatch")
    assert held(root) == 1


def test_sources_require_exact_copy_inventory(tmp_path):
    files = report(tmp_path)
    companions = sources(files)
    pins = {entry["path"]: (entry["bytes"], entry["sha256"]) for entry, _ in files}
    pins.update({k: (len(v), sha(v)) for k, v in companions.items()})
    (tmp_path / "sources.tsv").write_bytes(companions["sources.tsv"])
    for name, pin, message in [
        ("donor_report.txt", None, "incomplete report"),
        ("missing.txt", None, "incomplete sources"),
        (PAPER, None, "source copy mismatch"),
        (DOC, (3, sha(b"bad")), "invalid source path"),
        (f"sources/papers/{sha(b'more')}.pdf", (4, sha(b"more")), "unlisted source copy"),
        ("sources/papers/sub/x", (3, sha(b"pdf")), "invalid source path"),
        ("sources/other", (3, sha(b"pdf")), "invalid source path"),
    ]:
        changed = pins.copy()
        if pin is None:
            del changed[name]
        else:
            changed[name] = pin
        with pytest.raises(Refused, match=message):
            validate_assets(tmp_path, changed, {})

    for before, after, message in [
        (b"../../../sources/", b"../../sources/", "invalid source link"),
        (b"donor_report.txt", b"../donor_report.txt", "sources report mismatch"),
        (b"https://example.org", f"v6/{DB}#".encode(), "missing source catalog"),
        (b"https://example.org", b"v6/manifest.json#/e_kernel/install", "missing source manifest"),
    ]:
        table = companions["sources.tsv"].replace(before, after)
        (tmp_path / "sources.tsv").write_bytes(table)
        changed = {**pins, "sources.tsv": (len(table), sha(table))}
        with pytest.raises(Refused, match=message):
            validate_assets(tmp_path, changed, {})


def test_survey_ranker_profile_accepted_and_pinned(fake_genome_sync, tmp_path):
    client = fake_genome_sync
    fixture = make_delivery(tmp_path / "kernel")
    base_files = report(tmp_path)
    profile = b'{"schema": "genome-engine/survey-ranker-profile/1", "terms": []}\n'
    file_map = {entry["path"]: data for entry, data in base_files}
    index_obj = __import__("json").loads(file_map["agent_index.json"])
    index_obj["files"]["survey_ranker_profile.json"] = sha(profile)
    file_map["survey_ranker_profile.json"] = profile
    file_map["agent_index.json"] = encode(index_obj)
    bind_report(file_map)
    extra = [_plain(name, data) for name, data in file_map.items()]
    package(client, fixture, 1, extra=extra)
    sync(client)
    root = client.destination
    bundle = root / _manifest(client)["active_results"][ASSAY]["local_path"]
    assert (bundle / "survey_ranker_profile.json").read_bytes() == profile
    assert verify(root, ASSAY)["generation"] == 1

    # Tampered digest fails validation.
    bad_map = dict(file_map)
    bad_map["survey_ranker_profile.json"] = b'{"tampered": true}\n'
    package(client, fixture, 2, extra=[_plain(name, data) for name, data in bad_map.items()])
    sync(client, fail="report file mismatch")

    # Unlisted non-inventory file still fails validation.
    unlisted = dict(file_map)
    unlisted_idx = __import__("json").loads(file_map["agent_index.json"])
    unlisted_idx["files"]["unexpected.json"] = sha(b"{}")
    unlisted["unexpected.json"] = b"{}"
    unlisted["agent_index.json"] = encode(unlisted_idx)
    bind_report(unlisted)
    package(client, fixture, 3, extra=[_plain(name, data) for name, data in unlisted.items()])
    sync(client, fail="invalid evidence inventory")
