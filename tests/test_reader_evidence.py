"""Exercise the unsigned catalog using an independently assembled report."""

import os
from typing import Any

import duckdb
import pytest
from test_native_activation import (
    ASSAY,
    EMPTY,
    SAMPLE,
    held,
    make_delivery,
    package,
    recalls,
    sync,
)
from test_sync_integration import _encoded, _manifest, _plain

from genome_sync.assets import validate_assets
from genome_sync.reader import Reader, verify
from genome_sync.storage import SELECTOR, Refused, SnapshotStaleWithdrawn, encode, sha

# Two questions that DuckDB 2.0.1 answers with 0 and with 20, 20 unless two of its steps are off. They need stored tables.
FAULTS = {
    """SELECT CASE WHEN sum(x) >= 1 THEN 1 ELSE 0 END AS answer
       FROM (SELECT l.k, l.x FROM {0}left_side l LEFT JOIN {0}right_side r ON r.k = l.k AND r.tag IN ('b', 'c'))""": [1],
    """SELECT e1.o AS answer FROM {0}link JOIN {0}ends e1 ON a = e1.k JOIN {0}ends e2 ON b = e2.k
       UNION ALL SELECT e2.o FROM {0}link JOIN {0}ends e1 ON a = e1.k JOIN {0}ends e2 ON b = e2.k""": [10, 20],
}


def fault_answers(ask, prefix=""):
    return [sorted(row["answer"] for row in ask(sql.format(prefix))) for sql in FAULTS]


def report(tmp_path, *, defect="", withdrawals: dict[str, Any] = EMPTY, mode="SR", calls=None):
    path = tmp_path / "donor.duckdb"
    ledger = {
        "as_of": withdrawals["as_of"],
        "withdrawal_epoch": 7,
        "corrections": [],
        "entries": [{"target": k, "reason": v} for k, v in sorted(withdrawals["entries"].items())],
    }
    journal = sha(encode(ledger, wire=True))
    with duckdb.connect(str(path)) as db:
        db.execute(
            "CREATE TABLE primary_sample AS SELECT ? AS sample_id, 'deepvariant' AS lineage, "
            "? AS source_sha256, ? AS ploidy_basis",
            ["another" if defect == "sample" else SAMPLE, sha(b"calls") if defect == "calls" or not calls else calls,
             "sample_swap" if defect == "swap" else "unresolved"],
        )
        db.execute("CREATE TABLE observations AS SELECT ?::INTEGER AS depth", [12 if mode == "SR" else 21])
        db.execute("CREATE TABLE left_side AS FROM (VALUES (1, 1), (1, 0), (1, 0)) t(k, x)")
        db.execute("CREATE TABLE right_side AS FROM (VALUES (1, 'a')) t(k, tag)")
        db.execute("CREATE TABLE ends AS FROM (VALUES (1, 10), (2, 20)) t(k, o)")
        db.execute("CREATE TABLE link AS SELECT 1 AS a, 2 AS b")
        if (ledger["entries"] or calls) and defect != "absent":
            db.execute(
                "CREATE TABLE catalog_provenance AS SELECT ? AS store_sha256, "
                "? AS k_ref_sha256, ? AS journal_sha256, ? AS manifest_sha256",
                [sha(b"old" if defect == "old_store" else b"store"),
                 sha(b"wrong" if defect == "knowledge" else b"reference"),
                 sha(b"old") if defect == "journal" else journal,
                 sha(b"bad" if defect == "ingest" else b"ingest")],
            )
            if defect == "duplicate":
                db.execute("INSERT INTO catalog_provenance FROM catalog_provenance")
    files = {"donor.duckdb": path.read_bytes()}
    index = encode(
        {
            "schema": "genome-engine/agent-index/2" if defect == "old" else "genome-engine/agent-index/3",
            "assay": mode,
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
    files.update({name: b"{}" for name in ("claim_manifest.json", "claim_manifest.sig.json", "report_items.json")})
    files["agent_index.json"] = index
    digest = sha(b"another") if defect == "index" else sha(index)
    files["donor_report.txt"] = f"Evidence index · agent_index.json · unsigned · SHA-256 {digest}\n".encode()
    if defect == "missing":
        del files["donor.duckdb"]
    if defect == "digest":
        files["donor.duckdb"] = b"[]"
    return [_plain(name, data) for name, data in files.items()]


@pytest.mark.parametrize("defect", ["", "absent", "old_store", "knowledge", "journal", "duplicate"])
def test_rebuilt_catalog_requires_current_provenance(fake_genome_sync, tmp_path, defect):
    client = fake_genome_sync
    fixture = make_delivery(tmp_path / "kernel")
    ledger = recalls(fixture)
    objects, manifest, target = fixture
    package(client, (objects, dict(manifest, withdrawals=ledger), target), 2,
            currency={"withdrawals": ledger}, extra=report(tmp_path, defect=defect, withdrawals=ledger))
    sync(client)
    if defect:
        with pytest.raises(SnapshotStaleWithdrawn, match="catalog rebuild"):
            Reader(client.destination, ASSAY, database="donor.duckdb")
    else:
        with Reader(client.destination, ASSAY, database="donor.duckdb") as current:
            assert current.query("FROM observations") == [{"depth": 12}]


@pytest.mark.parametrize("defect,reason", [
    ("absent", "missing catalog rebuild"),
    ("old_store", "stale catalog rebuild"),
    ("sample", "catalog sample mismatch"),
])
def test_signed_answers_survive_invalid_catalog(fake_genome_sync, tmp_path, defect, reason):
    client = fake_genome_sync
    fixture = make_delivery(tmp_path / "kernel")
    if defect == "sample":
        package(client, fixture, 1, extra=report(tmp_path, defect=defect))
    else:
        ledger = recalls(fixture)
        objects, manifest, target = fixture
        package(client, (objects, dict(manifest, withdrawals=ledger), target), 2,
                currency={"withdrawals": ledger}, extra=report(tmp_path, defect=defect, withdrawals=ledger))
    sync(client)
    with Reader(client.destination, ASSAY) as reader:
        assert reader.query("SELECT count(*) AS n FROM claims") == [{"n": 1}]
        assert not reader.query("FROM duckdb_databases() WHERE database_name='donor'")
        for query in ("gene_dossier('GENE')", "coverage_at('chr1',2001,2001)"):
            assert reader.query(f"SELECT status, reason FROM {query} WHERE source_db='donor'") == [
                {"status": "unavailable", "reason": reason}]
    assert verify(client.destination, ASSAY)["generation"] == (1 if defect == "sample" else 2)


def test_free_questions_avoid_the_two_faults_of_duckdb(fake_genome_sync, tmp_path):
    client = fake_genome_sync
    package(client, make_delivery(tmp_path / "kernel"), 1, extra=report(tmp_path))
    sync(client)
    with Reader(client.destination, ASSAY, database="donor.duckdb") as reader:
        assert fault_answers(reader.query) == list(FAULTS.values())
    # If this fails after an update of DuckDB, a fault is repaired and its step can go back on.
    with duckdb.connect(str(tmp_path / "donor.duckdb"), read_only=True) as db:
        assert fault_answers(lambda sql: [{"answer": value} for value, in db.execute(sql).fetchall()]) == [[0], [20, 20]]


def test_catalog_change_during_select_delivers_no_buffered_rows(fake_genome_sync, tmp_path):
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
    with Reader(client.destination, ASSAY, database="donor.duckdb") as old:
        seen, rows = [], []

        def correct(depth):
            sync(client)
            seen.append(depth)
            return depth

        old._db.create_function("correct", correct, ["INTEGER"], "INTEGER", side_effects=True)
        with pytest.raises(SnapshotStaleWithdrawn, match="withdrawn pin"):
            rows.extend(old.query("SELECT correct(depth) AS depth FROM observations"))
        assert seen == [12] and rows == []
    with Reader(client.destination, ASSAY, database="donor.duckdb") as current:
        assert current.query("FROM observations") == [{"depth": 12}]


def test_catalog_query_requires_a_current_lease(fake_genome_sync, tmp_path):
    client, root = fake_genome_sync, fake_genome_sync.destination
    fixture = make_delivery(tmp_path / "kernel")
    package(client, fixture, 1, extra=report(tmp_path))
    sync(client)
    with Reader(root, ASSAY, database="donor.duckdb") as reader:
        assert reader.query("FROM observations") == [{"depth": 12}]
        path = root / _manifest(client)["active_results"][ASSAY]["local_path"] / "donor.duckdb"
        data = path.read_bytes()
        path.chmod(0o600)
        path.write_bytes(data[:-1] + bytes([data[-1] ^ 1]))
        with pytest.raises(Refused):
            reader.query("FROM observations")
        path.write_bytes(data)
        package(client, fixture, 2, currency={"withdrawals": recalls(fixture)})
        sync(client, fail="withdrawals")
        with pytest.raises(SnapshotStaleWithdrawn):
            reader.query("FROM observations")
    with pytest.raises(Refused):
        Reader(root, ASSAY, database="../donor.duckdb")


def test_catalog_packed_queries_check_one_snapshot_before_and_after(fake_genome_sync, tmp_path, monkeypatch):
    from genome_sync import reader as module

    client = fake_genome_sync
    package(client, make_delivery(tmp_path / "kernel"), 1, extra=report(tmp_path))
    sync(client)
    queries = {
        "fields": "SELECT column_name FROM information_schema.columns WHERE table_name = 'observations'",
        "measurements": "SELECT depth FROM observations",
        "missing": "SELECT depth FROM observations WHERE FALSE",
        "ordered": "SELECT n FROM range(20_000) AS t(n) ORDER BY n DESC",
        # An inner column named q shadows a whole-row alias with the same name.
        "nullable": "SELECT depth, NULL AS q FROM observations",
    }
    packed = "SELECT " + ", ".join(
        f"ARRAY(SELECT struct_pack(*COLUMNS(*)) FROM ({sql})) AS {name}" for name, sql in queries.items()
    )
    with Reader(client.destination, ASSAY, database="donor.duckdb") as reader:
        checks = []
        check = module.check

        def checked(*args):
            checks.append(args[0])
            return check(*args)

        monkeypatch.setattr(module, "check", checked)
        expected = {name: reader.query(sql) for name, sql in queries.items()}
        assert expected["ordered"][0] == {"n": 19_999}
        assert expected["fields"] == [{"column_name": "depth"}]
        assert expected["missing"] == []
        assert expected["nullable"] == [{"depth": 12, "q": None}]
        path = client.destination / _manifest(client)["active_results"][ASSAY]["local_path"] / "donor.duckdb"
        assert checks == [path] * 10
        checks.clear()
        assert reader.query(packed) == [expected]
        assert checks == [path, path]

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


def test_catalog_must_belong_to_this_sample(fake_genome_sync, tmp_path):
    client = fake_genome_sync
    package(client, make_delivery(tmp_path / "kernel"), 1, extra=report(tmp_path, defect="sample"))
    sync(client)
    with pytest.raises(Refused, match="catalog sample mismatch"):
        Reader(client.destination, ASSAY, database="donor.duckdb")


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
    with Reader(root, ASSAY, database="donor.duckdb") as reader:
        assert reader.query("FROM observations") == [{"depth": 12}]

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
        (b"https://example.org", b"donor.duckdb#", "missing source catalog"),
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
    file_map["donor_report.txt"] = (
        f"Evidence index · agent_index.json · unsigned · SHA-256 {sha(file_map['agent_index.json'])}\n".encode()
    )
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
    unlisted["donor_report.txt"] = (
        f"Evidence index · agent_index.json · unsigned · SHA-256 {sha(unlisted['agent_index.json'])}\n".encode()
    )
    package(client, fixture, 3, extra=[_plain(name, data) for name, data in unlisted.items()])
    sync(client, fail="invalid evidence inventory")
