"""Schema-8 integration tests using the real donor binder and only synthetic B2."""

from __future__ import annotations

import errno
import json
import os
import pickle
import re
import shutil
import subprocess
import tempfile
from copy import deepcopy
from pathlib import Path

import duckdb
import pytest
from conftest import (
    SETUP_KEYS,
    _write_lab_snapshot,
    clone,
    make_fake_genome_sync,
    once,
)
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from test_sync_integration import (
    ASSAY,
    _encoded,
    _manifest,
    _plain,
    _run,
    _sync_results,
    _write_results_snapshot,
    _write_results_withdrawal,
)

from genome_sync.activation import (
    DB,
    LEASE,
    MANIFEST,
    MARKER,
    collect,
    open_store,
    rebind,
    recover,
    target,
)
from genome_sync.journal import COUNTERS, JOURNAL
from genome_sync.native import (
    DELIVERY_SCHEMA,
    DOMAIN,
    INSTALL,
    KERNEL_INSTALL_SCHEMA,
    KERNEL_MANIFEST_SCHEMA,
    REQUIRED_SIGNED_TABLES,
    WIRE_CONTRACT,
    canonical_table_digest,
)
from genome_sync.reader import Reader, verify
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

SAMPLE = "sample-001"
EMPTY = {"as_of": "2026-01-01T00:00:00.000000Z", "entries": {}, "corrections": {}}


@pytest.fixture(scope="session")
def delivery_bytes(seed_root):
    # Two builds of one DuckDB file differ in their bytes. A new release reuses the database of the
    # shared first store only if every worker publishes the same build.
    def build(root):
        (root / "delivery.pickle").write_bytes(pickle.dumps(make_delivery(root)))

    return pickle.loads((once(seed_root, "delivery", build) / "delivery.pickle").read_bytes())


def signed_tables_of(db_path: Path, tables=REQUIRED_SIGNED_TABLES) -> list[dict]:
    """Compute canonical manifest_signed_tables entries from a DuckDB file."""
    entries = []
    with duckdb.connect(str(db_path), read_only=True, config={"threads": "1"}) as db:
        for table in sorted(tables):
            cols = [
                name
                for name, in db.execute(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_schema = 'main' AND table_name = ? ORDER BY ordinal_position",
                    [table],
                ).fetchall()
            ]
            rows = db.execute(f'SELECT * FROM main."{table}"').fetchall()
            count, row_sha = canonical_table_digest(cols, rows)
            entries.append({"table": table, "rows": count, "canonical_rows_sha256": row_sha})
    return entries


def ask(client, sql, *assays):
    """Run `genome-sync query` for 1..N assays via stdin."""
    first, *rest = assays
    args = [client.command, "query", str(client.destination), first]
    for extra in rest:
        args.extend(["--with", extra])
    return subprocess.run(
        args,
        check=False,
        env=client.environment,
        input=sql,
        text=True,
        capture_output=True,
    )


def make_delivery(
    root,
    assay=ASSAY,
    *,
    paired=False,
    platform="illumina_sr",
    calls=None,
    rule="pilot-3",
    caveat=None,
    sample_defect="",
    extra_sql=None,
):
    root.mkdir(exist_ok=True)
    calls_sha = calls or sha(b"calls")
    assays = {
        assay: {
            "platform": platform,
            "plan_sha256": plan(1),
            "calls_sha256": calls_sha,
            "alignment_sha256": None,
        }
    }
    if paired:
        assays = {
            ASSAY: {
                "platform": "illumina_sr",
                "plan_sha256": plan(1),
                "calls_sha256": sha(b"calls"),
                "alignment_sha256": None,
            },
            assay: {
                "platform": "pacbio_hifi",
                "plan_sha256": plan(1),
                "calls_sha256": sha(b"other"),
                "alignment_sha256": None,
            },
        }
    manifest = {
        "schema": DELIVERY_SCHEMA,
        "contract": WIRE_CONTRACT,
        "delivery_mode": "v6_native",
        "sample_id": SAMPLE,
        "donor_id": "tester",
        "assays": assays,
        "withdrawals": EMPTY,
        "rule": rule,
    }
    db_file = root / DB
    if db_file.exists():
        db_file.unlink()
    with duckdb.connect(str(db_file), config={"threads": "1"}) as db:
        db.execute(
            "CREATE TABLE _internal_claims AS SELECT 'GENE' AS gene, 'value' AS status, 7 AS val, "
            "'gene/GENE' AS claim_id, ?::VARCHAR AS caveat, false AS is_withdrawn, 'signed_claim' AS evidence_tier",
            [caveat],
        )
        db.execute(
            "CREATE TABLE _internal_metadata AS SELECT 1::BIGINT AS generation, ? AS rule, 'signed_claim' AS evidence_tier",
            [rule],
        )
        db.execute(
            "CREATE TABLE _internal_prs (claim_id VARCHAR, status VARCHAR, score DOUBLE, evidence_tier VARCHAR)"
        )
        db.execute(
            "CREATE TABLE _internal_withdrawals (target VARCHAR, reason VARCHAR, evidence_tier VARCHAR)"
        )
        db.execute("CREATE VIEW claims AS SELECT * FROM _internal_claims")
        db.execute("CREATE VIEW snapshot_info AS SELECT generation, rule, evidence_tier FROM _internal_metadata")
        if paired:
            db.execute(
                "CREATE TABLE primary_sample (assay_id VARCHAR, sample_id VARCHAR, lineage VARCHAR, "
                "source_sha256 VARCHAR, ploidy_basis VARCHAR, evidence_tier VARCHAR)"
            )
            for aid, binding in sorted(assays.items()):
                db.execute(
                    "INSERT INTO primary_sample VALUES (?, ?, 'deepvariant', ?, 'unresolved', 'donor_observation')",
                    [aid, SAMPLE, binding["calls_sha256"]],
                )
        else:
            db.execute(
                "CREATE TABLE primary_sample AS SELECT ? AS sample_id, 'deepvariant' AS lineage, "
                "? AS source_sha256, ? AS ploidy_basis, 'donor_observation' AS evidence_tier",
                [
                    "another" if sample_defect == "sample" else SAMPLE,
                    sha(b"bad-calls") if sample_defect == "calls" else calls_sha,
                    "sample_swap" if sample_defect == "swap" else "unresolved",
                ],
            )
        depth = 21 if platform == "pacbio_hifi" else 12
        db.execute(
            "CREATE TABLE observations AS SELECT ?::INTEGER AS depth, 'donor_observation' AS evidence_tier",
            [depth],
        )
        db.execute(
            "CREATE TABLE left_side AS SELECT k, x, 'derived_lookup' AS evidence_tier "
            "FROM (VALUES (1, 1), (1, 0), (1, 0)) t(k, x)"
        )
        db.execute(
            "CREATE TABLE right_side AS SELECT k, tag, 'derived_lookup' AS evidence_tier "
            "FROM (VALUES (1, 'a')) t(k, tag)"
        )
        db.execute(
            "CREATE TABLE ends AS SELECT k, o, 'derived_lookup' AS evidence_tier "
            "FROM (VALUES (1, 10), (2, 20)) t(k, o)"
        )
        db.execute(
            "CREATE TABLE link AS SELECT 1 AS a, 2 AS b, 'derived_lookup' AS evidence_tier"
        )
        if extra_sql:
            db.execute(extra_sql)
        db.execute("COPY claims TO ? (FORMAT PARQUET)", [str(root / "claims.parquet")])
        db.execute("COPY (SELECT 1 AS score WHERE FALSE) TO ? (FORMAT PARQUET)", [str(root / "personal_prs.parquet")])
    objects = {
        "v6/" + DB: db_file.read_bytes(),
        "v6/START_HERE.md": b"test",
        "v6/shards/claims.parquet": (root / "claims.parquet").read_bytes(),
        "v6/shards/personal_prs.parquet": (root / "personal_prs.parquet").read_bytes(),
    }
    return objects, manifest, "site_call.copies/GENE@old"


def signed(objects, manifest):
    """Independent synthetic compiler. The withdrawal applies before the files are signed."""
    objects, manifest = objects.copy(), deepcopy(manifest)
    epoch = manifest.pop("epoch", 7)
    withdrawals = manifest["withdrawals"]
    with tempfile.TemporaryDirectory() as tmp:
        db_file = Path(tmp) / DB
        db_file.write_bytes(objects["v6/" + DB])
        if withdrawals["entries"]:
            with duckdb.connect(str(db_file), config={"threads": "1"}) as db:
                db.execute(
                    "UPDATE _internal_claims SET status='refused', val=NULL, is_withdrawn=true "
                    "WHERE claim_id NOT LIKE 'controls.fingerprint/%'"
                )
                for target_key, reason in sorted(withdrawals["entries"].items()):
                    db.execute(
                        "INSERT INTO _internal_withdrawals VALUES (?, ?, 'signed_claim')",
                        [target_key, reason],
                    )
                db.execute("COPY claims TO ? (FORMAT PARQUET)", [str(Path(tmp) / "claims.parquet")])
            objects["v6/" + DB] = db_file.read_bytes()
            objects["v6/shards/claims.parquet"] = (Path(tmp) / "claims.parquet").read_bytes()
        signed_tables = signed_tables_of(db_file)
    applied = {
        "as_of": withdrawals["as_of"],
        "withdrawal_epoch": epoch,
        "entries": [{"target": k, "reason": v} for k, v in sorted(withdrawals["entries"].items())],
        "corrections": [
            {"new_target": k, "replaced_target": old, "validation_note": note}
            for k, values in sorted(withdrawals["corrections"].items())
            for old, note in sorted(values.items())
        ],
    }
    journal_hash = sha(encode(applied, wire=True))
    objects["v6/" + JOURNAL] = encode({"journal": applied, "journal_sha256": journal_hash}, wire=True) + b"\n"
    db_bytes = objects["v6/" + DB]
    db_sha = sha(db_bytes)
    files = {k[3:]: sha(v) for k, v in objects.items() if k != "v6/" + DB}
    files[".reader.lock"] = sha(b"")
    document = {"schema": KERNEL_MANIFEST_SCHEMA, "files": files}
    origin = Path("/compiler/β")
    record = {
        "schema": KERNEL_INSTALL_SCHEMA,
        "install_root_sha256": sha(str(origin).encode()),
        "donor_id": manifest["donor_id"],
        "generation": manifest["generation"],
        "withdrawal_epoch": epoch,
        "as_of": applied["as_of"],
        "journal_relative_path": "ledger.json",
        "journal_sha256": journal_hash,
        "applied_ledger": journal_hash,
        "store_digest": sha(b"store"),
        "manifest_sha256": sha(encode(document, wire=True)),
        "manifest_signed_tables": signed_tables,
        "k_ref_digest": sha(b"reference"),
        "rule_release_digest": sha(manifest.pop("rule").encode()),
    }
    key = Ed25519PrivateKey.from_private_bytes(bytes(range(32)))
    digest_hex = sha(encode(record, wire=True))
    message = DOMAIN + encode(["test", digest_hex], wire=True)
    proof = {"key_id": "test", "sha256": digest_hex, "signature_hex": key.sign(message).hex()}
    manifest["e_kernel"] = {
        "manifest": document,
        "install": record,
        "proof": proof,
        "install_public_key": key.public_key().public_bytes_raw().hex(),
        "asset_bytes": {k[3:]: len(v) for k, v in objects.items() if k != "v6/" + DB},
    }
    manifest["database"] = {"file": DB, "bytes": len(db_bytes), "sha256": db_sha}
    return objects, manifest


def remote(client, assay=ASSAY):
    return Path(client.environment["FAKE_B2_ROOT"]) / client.donor / "results" / assay


def plan(number):
    return sha(f"publication {number}".encode())


def package(
    client,
    fixture,
    number,
    *,
    assay=ASSAY,
    day=None,
    publication=None,
    currency=None,
    compress=False,
    corrupt=False,
    extra=(),
):
    objects, manifest, _ = fixture
    assays = {k: dict(v) for k, v in manifest["assays"].items()}
    assays[assay] = dict(assays[assay], plan_sha256=plan(publication or number))
    objects, body = signed(objects, dict(manifest, donor_id=client.donor, generation=number, assays=assays))
    body = encode(body)
    payload = {
        **objects,
        "v6/manifest.json": body,
        "stage_a/result.tsv": str(number).encode(),
    }
    if corrupt:
        payload["v6/" + DB] = b"corrupt"
    encoded = {"v6/" + DB, "v6/manifest.json"} if compress else set()
    entries = [(_encoded if k in encoded else _plain)(k, v) for k, v in payload.items()]
    entries.extend(extra)
    _write_results_snapshot(
        client,
        entries,
        assay=assay,
        published_at=f"2026-01-{day or number:02}T00:00:00Z",
    )
    marker = remote(client, assay) / MARKER
    marker.write_bytes(
        encode(
            dict(
                load(marker),
                schema_version="donor-results-completion/v5",
                plan_sha256=plan(publication or number),
            )
        )
    )
    bulletin = {
        "donor_id": client.donor,
        "assay_id": assay,
        "sample_id": SAMPLE,
        "minimum_generation": 0,
        "withdrawals": EMPTY,
        "notices": {},
    }
    bulletin.update(currency or {})
    (remote(client, assay) / "_currency.json").write_bytes(encode(bulletin))


def sync(client, *args, fail=None, environment=None):
    result = _sync_results(client, *args, environment=environment)
    output = result.stdout + result.stderr
    assert (result.returncode == 0) == (fail is None), output
    if fail:
        assert fail in output, output
    return output


def held(root, assay=ASSAY):
    """The generation that stays installed while an update is open. Local verification must not vouch for it."""
    with pytest.raises(SnapshotStaleWithdrawn, match="update not verified"):
        verify(root, assay)
    return load(root / SELECTOR)["active_results"][assay]["identity"]["generation"]


def test_zstd(fake_genome_sync, delivery_bytes):
    client = fake_genome_sync
    package(client, delivery_bytes, 1, compress=True)
    sync(client)
    descriptor = _manifest(client)
    assert descriptor["schema"] == 8
    record = descriptor["active_results"][ASSAY]
    key = record["local_path"] + "/v6/" + DB
    assert descriptor["files"][key]["transport"]["encoding"] == "zstd"
    assert (client.destination / key).read_bytes() == delivery_bytes[0]["v6/" + DB]
    assert (target(client.destination, ASSAY, record) / DB).read_bytes() == delivery_bytes[0]["v6/" + DB]
    assert not list(client.destination.rglob("CURRENT"))
    assert verify(client.destination, ASSAY)["generation"] == 1
    with Reader(client.destination, ASSAY) as reader:
        assert reader.query("SELECT val FROM claims WHERE gene=?", ["GENE"]) == [{"val": 7}]
        for bad in ("UPDATE claims SET val=0", "SELECT 1; SELECT 2", "SELECT 1 AS a, 2 AS a"):
            with pytest.raises(Refused):
                reader.query(bad)
    sync(client)


@pytest.fixture(scope="session")
def first_store(seed_root, delivery_bytes):
    def build(root):
        client = make_fake_genome_sync(root)
        package(client, delivery_bytes, 1)
        sync(client)

    return once(seed_root, "native", build)


@pytest.fixture
def active(fake_genome_sync, first_store):
    # Amortize the first sync across tests. Each case gets its
    # own verified rebind at a distinct absolute path and isolated fake B2.
    return clone(first_store, fake_genome_sync, f"results/{ASSAY}")


def recalls(fixture, day=2):
    return dict(
        EMPTY,
        entries={fixture[2]: "recalled"},
        as_of=f"2026-01-{day:02}T00:00:00.000000Z",
    )


def test_withdrawal_during_sql(active, delivery_bytes):
    client = active
    package(client, delivery_bytes, 2, currency={"withdrawals": recalls(delivery_bytes)})
    seen = []
    with Reader(client.destination, ASSAY) as reader:

        def revoke(value):
            seen.append(value)
            sync(client, fail="withdraw")
            return value

        reader._db.create_function("revoke_now", revoke, ["BIGINT"], "BIGINT", side_effects=True)
        delivered = []
        with pytest.raises(SnapshotStaleWithdrawn):
            delivered.extend(reader.query("""
                SELECT ARRAY(SELECT struct_pack(*COLUMNS(*)) FROM (SELECT val FROM claims)) AS values_read,
                       (SELECT revoke_now(generation) FROM snapshot_info) AS withdrawn
            """))
        assert delivered == []
        assert seen == [1]
        with pytest.raises(SnapshotStaleWithdrawn):
            reader.query("SELECT 1")
    with pytest.raises(SnapshotStaleWithdrawn):
        verify(client.destination, ASSAY)
    obj, meta, claim = delivery_bytes
    updated = recalls(delivery_bytes)
    package(client, (obj, dict(meta, withdrawals=updated), claim), 3, currency={"withdrawals": updated})
    sync(client)
    with Reader(client.destination, ASSAY) as reader:
        assert reader.query("SELECT status,val FROM claims") == [{"status": "refused", "val": None}]


def test_withdrawal_takes_priority_over_sql_error(active, delivery_bytes):
    import traceback

    package(active, delivery_bytes, 2, currency={"withdrawals": recalls(delivery_bytes)})
    seen = []
    sentinel = "private-payload-489163"

    def revoke(value):
        seen.append(value)
        sync(active, fail="withdraw")
        return sentinel

    with Reader(active.destination, ASSAY) as reader:
        # Positive control proves the SQL failure ordinarily exposes its input.
        with pytest.raises(duckdb.Error, match=sentinel):
            reader._db.execute("SELECT error(?)", [sentinel]).fetchall()
        reader._db.create_function("revoke_now", revoke, ["INTEGER"], "VARCHAR", side_effects=True)
        with pytest.raises(SnapshotStaleWithdrawn) as refused:
            reader.query("SELECT error(revoke_now(val)) FROM claims")
        assert seen == [7]
        assert refused.value.__context__ is None
        assert sentinel not in "".join(traceback.format_exception(refused.value))


def test_packed_query_lost_lease_discards_results(active):
    with Reader(active.destination, ASSAY) as reader:
        lease = reader._pins[ASSAY].folder / LEASE

        def replace_lease(value):
            lease.unlink()
            lease.touch()
            return value

        reader._db.create_function("replace_lease", replace_lease, ["INTEGER"], "INTEGER", side_effects=True)
        delivered = []
        with pytest.raises(Refused, match="lost lease"):
            delivered.extend(reader.query("""
                SELECT ARRAY(SELECT struct_pack(*COLUMNS(*)) FROM (SELECT gene FROM claims)) AS genes,
                       (SELECT replace_lease(val) FROM claims) AS changed
            """))
        assert delivered == []
        assert not os.path.samestat(os.fstat(reader._pins[ASSAY].lease.fileno()), lease.lstat())


def test_query_limits_include_nested_rows_and_bytes(active, monkeypatch):
    from genome_sync import reader as module

    plain = "SELECT ? AS symbol FROM range(2)"
    packed = f"SELECT ARRAY(SELECT struct_pack(*COLUMNS(*)) FROM ({plain})) AS symbols"
    expected = [{"symbol": "α"}] * 2
    result = [{"symbols": expected}]
    size = len(repr(result[0]).encode("utf-8"))
    with Reader(active.destination, ASSAY) as reader:
        monkeypatch.setattr(module, "MAX_ROWS", 3)
        monkeypatch.setattr(module, "MAX_RESULT_BYTES", size)
        assert reader.query(packed, ["α"]) == result
        monkeypatch.setattr(module, "MAX_RESULT_BYTES", size - 1)
        with pytest.raises(Refused, match="byte limit"):
            reader.query(packed, ["α"])
        monkeypatch.setattr(module, "MAX_ROWS", 2)
        assert reader.query(plain, ["α"]) == expected
        with pytest.raises(Refused, match="row limit"):
            reader.query(packed, ["α"])
        with pytest.raises(Refused, match="row limit"):
            reader.query("FROM range(3)")


def test_query_locks_configuration_and_discards_sql_errors(active):
    with Reader(active.destination, ASSAY) as reader:
        settings = reader.query("""SELECT
            current_setting('threads') AS threads,
            current_setting('memory_limit') AS memory_limit,
            current_setting('enable_external_access') AS external_access,
            current_setting('autoload_known_extensions') AS autoload,
            current_setting('autoinstall_known_extensions') AS autoinstall,
            current_setting('python_enable_replacements') AS replacements,
            current_setting('lock_configuration') AS locked""")
        assert settings == [{
            "threads": 2,
            "memory_limit": "2.7 GiB",
            "external_access": False,
            "autoload": False,
            "autoinstall": False,
            "replacements": False,
            "locked": True,
        }]
        for invalid in (
            "SET enable_external_access=true",
            "LOAD json",
            "SELECT ARRAY(SELECT struct_pack(*COLUMNS(*)) FROM (FROM claims)), (SELECT error(gene) FROM claims)",
            "SELECT CAST(gene AS INTEGER) FROM claims",
            "SELECT 'private-GENE",
        ):
            delivered = []
            with pytest.raises(Refused) as refused:
                delivered.extend(reader.query(invalid))
            assert delivered == []
            assert "GENE" not in str(refused.value)
            assert refused.value.__context__ is None
        assert reader.query("SELECT gene FROM claims") == [{"gene": "GENE"}]


def test_integrity_and_private_scan(active, delivery_bytes):
    client, root = active, active.destination
    package(client, delivery_bytes, 2)
    next(remote(client).rglob("*.parquet")).unlink()
    sync(client, fail="listing differs")
    with Reader(root, ASSAY) as reader, pytest.raises(SnapshotStaleWithdrawn, match="update not verified"):
        reader.query("SELECT 1")
    # Repair and verify the incomplete release before exercising SQL isolation.
    package(client, delivery_bytes, 2)
    sync(client)
    selector = root / SELECTOR
    prior = selector.read_bytes()
    with Reader(root, ASSAY) as reader:
        for key in (
            "remote_activation_validated",
            "local_materialization_complete",
            *COUNTERS,
        ):
            for bad in (None, False, 1):
                descriptor = json.loads(prior)
                record = descriptor["active_results"][ASSAY]
                if bad is None:
                    del record[key]
                else:
                    record[key] = bad
                selector.write_bytes(encode(descriptor))
                with pytest.raises(Refused, match="incomplete"):
                    reader.query("SELECT 1")
        selector.write_bytes(prior)
        shard = reader._pins[ASSAY].folder / "shards/claims.parquet"
        data, stamp = shard.read_bytes(), shard.stat().st_mtime_ns
        forged = data[:20] + bytes([data[20] ^ 1]) + data[21:]
        shard.unlink()
        with pytest.raises(Refused, match="membership"):
            reader.query("SELECT 1")
        for damage in (data[:20], forged):
            shard.write_bytes(damage)
            os.utime(shard, ns=(stamp, stamp))
            with pytest.raises(Refused):
                reader.query("SELECT 1")
        shard.write_bytes(data)
        from genome_sync.reader import QueryRefused

        with pytest.raises(QueryRefused, match="SELECT failed"):
            reader.query("FROM read_parquet(?)", [str(shard)])

        def swap(value):
            shard.write_bytes(forged)
            return value

        reader._db.create_function("swap", swap, ["BIGINT"], "BIGINT", side_effects=True)
        with pytest.raises(Refused, match="SHA-256"):
            reader.query("SELECT swap(generation) FROM snapshot_info")
        assert reader._db.execute("SELECT gene FROM claims").fetchall() == [("GENE",)]
        shard.write_bytes(data)
        assert reader.query("SELECT gene FROM claims") == [{"gene": "GENE"}]


def test_failed_transfer_audit_and_recapture(active, delivery_bytes, tmp_path):
    client, root = active, active.destination
    prior = (root / SELECTOR).read_bytes()
    with Reader(root, ASSAY) as reader:
        package(client, delivery_bytes, 2, corrupt=True)
        sync(client, fail="inner inventory")
        package(client, delivery_bytes, 2)
        notice = _write_results_withdrawal(client)
        late = tmp_path / "late.json"
        (remote(client) / "_WITHDRAWN.json").rename(late)
        sync(
            client,
            fail="changed during download",
            environment={
                **client.environment,
                "FAKE_B2_WITHDRAWAL_ON_RESULT_DOWNLOAD": str(late),
            },
        )
        assert notice in load(root / HISTORY)["withdrawals"].values()
        with pytest.raises(SnapshotStaleWithdrawn, match="update not verified"):
            reader.query("SELECT generation FROM snapshot_info")
        obj, meta, claim = delivery_bytes
        updated = recalls(delivery_bytes)
        package(client, (obj, dict(meta, withdrawals=updated), claim), 3, currency={"withdrawals": updated})
        _write_results_withdrawal(client, plan_sha256=plan(1))
        journal = root / BASE / JOURNAL
        before = len(journal.read_bytes().splitlines())
        sync(
            client,
            fail="Download failed",
            environment={
                **client.environment,
                "FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "stage_a/result.tsv",
            },
        )
        assert len(journal.read_bytes().splitlines()) == before + 2
        assert (root / SELECTOR).read_bytes() == prior
        with pytest.raises(SnapshotStaleWithdrawn):
            reader.query("SELECT 1")
    sync(client)
    assert verify(root, ASSAY)["generation"] == 3


def test_moved_store_and_rebind(active):
    root = active.destination.rename(active.destination.with_name("donor's new folder"))
    before = (root / BASE / JOURNAL).read_bytes()
    with pytest.raises(Refused, match="moved"):
        verify(root, ASSAY)
    rebind(root)
    assert (root / BASE / JOURNAL).read_bytes() == before
    assert verify(root, ASSAY)["generation"] == 1


@pytest.mark.parametrize("status", ["withdrawn", "superseded"])
def test_notice_only_and_repair(active, status):
    client, root = active, active.destination
    notice = _write_results_withdrawal(
        client,
        status=status,
        replacement_plan_sha256=plan(2) if status == "superseded" else "",
    )
    results = remote(client)
    (remote(client) / "_currency.json").unlink()
    (results / MARKER).rename(root.parent / "old")
    sync(client, fail=status)
    (results / "_WITHDRAWN.json").unlink()
    (root.parent / "old").rename(results / MARKER)
    (root / HISTORY).unlink()
    with pytest.raises(OSError):
        verify(root, ASSAY)
    recover(root)
    assert notice in load(root / HISTORY)["withdrawals"].values()
    with pytest.raises(SnapshotStaleWithdrawn):
        rebind(root)
    sync(client, fail=status)
    with pytest.raises(SnapshotStaleWithdrawn):
        verify(root, ASSAY)


def test_monotone_rollback_and_minimum(active, delivery_bytes):
    client = active
    package(client, delivery_bytes, 2)
    sync(client)
    objects, manifest, claim = delivery_bytes
    changed = json.loads(encode(manifest))
    changed["assays"][ASSAY]["calls_sha256"] = sha(b"changed")
    package(client, (objects, changed, claim), 3, publication=1)
    sync(client, fail="immutable plan binding")
    for number, day, publication, error in [
        (1, 5, 7, "generation"),
        (2, 5, 7, "generation"),
        (3, 2, 4, "rollback"),
    ]:
        package(client, delivery_bytes, number, day=day, publication=publication)
        sync(client, fail=error)
    package(client, delivery_bytes, 3, currency={"minimum_generation": 4})
    sync(client, fail="minimum")
    with pytest.raises(SnapshotStaleWithdrawn):
        verify(client.destination, ASSAY)
    package(client, delivery_bytes, 4)
    sync(client, fail="rollback")
    package(client, delivery_bytes, 4, currency={"minimum_generation": 4})
    sync(client)
    assert verify(client.destination, ASSAY)["generation"] == 4


def test_gc_with_lease_and_late_revocation(active, delivery_bytes):
    client, root = active, active.destination
    journal = root / BASE / JOURNAL
    with Reader(root, ASSAY) as reader:
        folder = reader._pins[ASSAY].folder
        local = root / reader._pins[ASSAY].record["local_path"]
        for number in range(2, 6):
            prior = journal.read_bytes()
            package(client, delivery_bytes, number)
            sync(client)
            assert journal.read_bytes().startswith(prior)
        assert _manifest(client)["retained_files"]
        assert collect(root, prune=True) == [folder]
        assert not _manifest(client)["retained_files"]
        assert {load(f)["generation"] for f in folder.parent.glob("*/install.json")} == {1, 3, 4, 5}
        # Even a valid lease cannot release old rows after a selector swap.
        with pytest.raises(SnapshotStaleWithdrawn, match="install changed"):
            reader._check()
        package(client, delivery_bytes, 6)
        _write_results_withdrawal(
            client,
            plan_sha256=plan(1),
            status="superseded",
            replacement_plan_sha256=plan(6),
        )
        sync(client, "--prune")
        with pytest.raises(SnapshotStaleWithdrawn):
            reader._check()
        assert folder.exists() and local.exists()
        assert reader.query("SELECT 1 AS n") == [{"n": 1}]
        assert reader._pins[ASSAY].manifest["generation"] == 6
    assert not collect(root) and not folder.exists() and not local.exists()
    assert len(list(folder.parent.iterdir())) == 3
    assert verify(root, ASSAY)["generation"] == 6


def test_malformed_sibling_and_marker_dry_run(active, delivery_bytes):
    client, root = active, active.destination
    package(client, delivery_bytes, 2)
    notice = _write_results_withdrawal(client, plan_sha256=plan(1))
    results = remote(client)
    (results / MARKER).write_text("{")
    sibling = remote(client, "other")
    sibling.mkdir()
    (sibling / "_currency.json").write_text("{}")
    before = {x: x.read_bytes() for x in root.rglob("*") if x.is_file()}
    sync(client, "--dry-run", fail="withdrawal")
    assert before == {x: x.read_bytes() for x in root.rglob("*") if x.is_file()}
    sync(client, fail="withdrawal")
    assert notice in load(root / HISTORY)["withdrawals"].values()
    (sibling / "_currency.json").unlink()
    next_notice = _write_notice_file(results, dict(notice, plan_sha256=plan(2)))
    sync(client, fail="invalid JSON")
    assert next_notice in load(root / HISTORY)["withdrawals"].values()
    with pytest.raises(SnapshotStaleWithdrawn):
        verify(root, ASSAY)


def _write_notice_file(results, notice):
    (results / "_WITHDRAWN.json").write_bytes(encode(notice))
    return notice


def test_pending_and_prefix_recovery(active, delivery_bytes, monkeypatch):
    from copy import deepcopy

    from genome_sync import journal

    root = active.destination
    store = journal.Journal(root, active.donor)
    before = store.path.read_bytes()
    floor = root / BASE / ASSAY / "generation.json"
    projection = floor.with_name("withdrawals.json")
    with store.writer(), store.visibility(True), monkeypatch.context() as patch:
        chain = store.replay()
        state = deepcopy(chain[next(reversed(chain))])
        state["streams"][ASSAY]["withdrawals"] = recalls(delivery_bytes)
        original = journal.put

        def interrupt(path, data):
            if path == projection:
                raise InterruptedError("projection")
            return original(path, data)

        patch.setattr(journal, "put", interrupt)
        with pytest.raises(InterruptedError):
            store.record(chain, state)
    complete = store.path.read_bytes()
    assert complete == before + store.pending.read_bytes() + b"\n"
    with pytest.raises(SnapshotStaleWithdrawn):
        verify(root, ASSAY)
    pending = store.pending.read_bytes()
    for damage in (before + b"invalid", before.split(b"\n")[0] + b"\n"):
        store.path.write_bytes(damage)
        with pytest.raises(Refused, match="pending|torn"):
            recover(root)
        assert store.pending.exists() and store.path.read_bytes() == damage
    for damage in (before, complete[:-3], complete):
        store.path.write_bytes(damage)
        store.pending.write_bytes(pending)
        with pytest.raises(SnapshotStaleWithdrawn):
            verify(root, ASSAY)
        recover(root)
        assert store.path.read_bytes() == complete
    assert not store.pending.exists()
    assert load(projection)["entries"] == recalls(delivery_bytes)["entries"]
    with pytest.raises(SnapshotStaleWithdrawn):
        verify(root, ASSAY)
    store.path.write_bytes(before)
    with pytest.raises(Refused, match="ahead"):
        recover(root)
    store.path.write_bytes(complete)
    projection.unlink()
    recover(root)
    assert load(projection)["entries"] == recalls(delivery_bytes)["entries"]
    with pytest.raises(SnapshotStaleWithdrawn):
        rebind(root)
    obj, meta, claim = delivery_bytes
    updated = recalls(delivery_bytes)
    package(active, (obj, dict(meta, withdrawals=updated), claim), 2, currency={"withdrawals": updated})
    sync(active)
    with Reader(root, ASSAY) as reader:
        assert reader.query("SELECT val FROM claims") == [{"val": None}]
        old = delivery_bytes[2]
        new = dict(
            recalls(delivery_bytes),
            corrections={"site_call.copies/GENE@next": {old: "reviewed"}},
        )
        package(active, delivery_bytes, 2, currency={"withdrawals": new})
        (remote(active) / MARKER).unlink()
        sync(active, fail="incomplete")
        with pytest.raises(SnapshotStaleWithdrawn):
            reader.query("SELECT 1")
    floor.write_bytes(encode(dict(load(floor), generation=8)))
    with pytest.raises(Refused, match="ahead"):
        recover(root)


def test_interrupted_reservation_retry(active, delivery_bytes, monkeypatch):
    from genome_sync import activation

    root = active.destination
    before = (root / SELECTOR).read_bytes()
    package(active, delivery_bytes, 2)
    sync(active)
    current = (root / SELECTOR).read_bytes()
    journal = root / BASE / JOURNAL
    lines = journal.read_bytes()
    # Recreate the durable cut immediately before the descriptor rename.
    (root / SELECTOR).write_bytes(before)
    with pytest.raises(Refused, match="floor"):
        verify(root, ASSAY)
    package(active, delivery_bytes, 2, publication=7, day=4)
    sync(active, fail="generation")
    package(active, delivery_bytes, 2)
    sync(active)
    assert journal.read_bytes() == lines
    assert verify(root, ASSAY)["generation"] == 2
    assert (
        _manifest(active)["active_results"][ASSAY]["identity"]
        == json.loads(current)["active_results"][ASSAY]["identity"]
    )

    # A failure after rename must leave the complete successor selected.
    def fail_guides(*_):
        raise InterruptedError("after rename")

    monkeypatch.setattr(activation, "guides", fail_guides)
    with pytest.raises(InterruptedError):
        rebind(root)
    assert verify(root, ASSAY)["generation"] == 2


def test_unchanged_sync_keeps_the_report_on_a_full_disk(fake_genome_sync, delivery_bytes, tmp_path, monkeypatch):
    from test_reader_evidence import report

    from genome_sync import activation

    client, root = fake_genome_sync, fake_genome_sync.destination
    package(client, delivery_bytes, 1, extra=report(tmp_path))
    sync(client)
    before = (root / "results/donor_report.txt").read_bytes()
    store, put = open_store(root), activation.put

    def full(path, *arguments):
        if path == store.selector:
            raise OSError(errno.ENOSPC, "No space left on device")
        put(path, *arguments)

    monkeypatch.setattr(activation, "put", full)
    with store.writer():
        chain = store.replay()
        prior = activation.heads(store, chain)
        with pytest.raises(OSError, match="No space left"):
            activation.publish(store, chain, prior, deepcopy(prior))
    assert (root / "results/donor_report.txt").read_bytes() == before
    assert verify(root, ASSAY)["generation"] == 1


def test_guide_links_only_the_current_report_and_evidence(fake_genome_sync, delivery_bytes, tmp_path):
    from test_reader_evidence import report, sources

    client = fake_genome_sync
    files = report(tmp_path)
    package(client, delivery_bytes, 1, extra=files + [_encoded(k, v) for k, v in sources(files).items()])
    sync(client)
    path = client.destination / "START_HERE.md"
    guide = path.read_text()
    base = _manifest(client)["active_results"][ASSAY]["local_path"]
    assert ".whl" not in guide  # Nothing delivers a wheel into this folder.
    assert "genome-sync query . shortread" in guide
    assert "](results/donor_report.txt)" in guide
    report_path = client.destination / "results/donor_report.txt"
    body = (client.destination / base / "donor_report.txt").read_bytes()
    assert report_path.read_bytes().endswith(body)
    assert sha(body) in report_path.read_text()
    assert verify(client.destination, ASSAY)["manifest_sha256"] in report_path.read_text()
    report_path.write_bytes(body)
    with pytest.raises(Refused, match="current report mismatch"):
        verify(client.destination, ASSAY)
    report_assets = ("agent_index.json", "claim_manifest.json", "claim_manifest.sig.json", "report_items.json", "sources.tsv")
    for asset in (*report_assets, f"v6/{DB}"):
        assert f"]({base}/{asset})" in guide
        assert (client.destination / base / asset).is_file()
    assert "labs/" not in guide
    assert "site_call ID uses a 0-based position" in guide and "VCF POS is 1-based" in guide
    assert "start0/end0 are 0-based, half-open" in guide
    assert "[gap …]" in guide and "is_withdrawn = false" in guide
    assert "genome-sync query . ASSAY" in guide
    assert "SET disabled_optimizers='statistics_propagation,common_subplan'" in guide
    assert not re.search(r"genome-sync local verify(?! \S+ \S+`)", guide)
    assert all(name not in guide for name in ("caller_sv", "caller_sv_pairs", "caller_sv_genes"))
    shutil.rmtree(remote(client).parents[1] / "sources")
    package(client, delivery_bytes, 2)
    sync(client)
    current = path.read_text()
    assert not report_path.exists() and "To read the report yourself" not in current
    assert base not in current and all(f"/{asset})" not in current for asset in report_assets)


def test_current_report_preserves_scope_and_disappears_on_recall(fake_genome_sync, tmp_path):
    from test_reader_evidence import report

    client, root = fake_genome_sync, fake_genome_sync.destination
    fixture = make_delivery(tmp_path / "pair", "paired", paired=True)
    files = report(tmp_path, assays=[ASSAY, "paired"])
    for assay in (ASSAY, "paired"):
        package(client, fixture, 1, assay=assay, extra=files)
    sync(client)
    path = root / "results/donor_report.txt"
    paired = path.read_text()
    assert paired.count("Evidence index ·") == 1
    assert f"paired (pacbio_hifi), {ASSAY} (illumina_sr)" in paired
    assert verify(root, ASSAY)["manifest_sha256"] == verify(root, "paired")["manifest_sha256"]

    # Equal prose and sample IDs from independent manifests must stay distinct.
    for assay in (ASSAY, "paired"):
        sub = tmp_path / assay
        package(client, make_delivery(sub, assay), 2, assay=assay, extra=report(sub, assays=[assay]))
    sync(client)
    independent = path.read_text()
    assert independent.count("Evidence index ·") == 2
    assert independent.count("Report SHA-256:") == 2
    assert "Read the sections independently" in independent
    for assay in (ASSAY, "paired"):
        assert verify(root, assay)["manifest_sha256"] in independent
    _write_results_withdrawal(client, plan_sha256=plan(2))
    (remote(client, "paired") / MARKER).write_bytes(b"{")
    sync(client, fail="invalid JSON")
    assert not path.exists()
    with pytest.raises(SnapshotStaleWithdrawn):
        verify(root, ASSAY)


def test_report_names_the_command_that_sees_a_withdrawal(fake_genome_sync, delivery_bytes, tmp_path):
    """A plain sync follows the saved choice. With only "lab" saved it succeeds although the host has withdrawn the report."""
    from test_reader_evidence import report
    from test_sync_integration import _run, _setup

    client, root = fake_genome_sync, fake_genome_sync.destination
    _setup(client)  # It saves "lab" as the only section.
    package(client, delivery_bytes, 1, extra=report(tmp_path))
    sync(client)
    path = root / "results/donor_report.txt"
    current = path.read_bytes()
    advice = re.search(r"^Run genome-sync (.+) before citing\.$", current.decode(), re.MULTILINE)
    assert advice, current.decode()
    assert "Check that Destination names this store." in current.decode()
    assert "Reopen results/donor_report.txt here only after “Sync complete.”" in current.decode()
    named = advice[1].split()
    # An older client wrote another heading. The next sync of the same release replaces it.
    path.write_bytes(current.replace(advice[0].encode(), b"Check withdrawals before citing."))
    with pytest.raises(Refused, match="current report mismatch"):
        verify(root, ASSAY)
    done = _run(client, *named)  # The command follows the saved destination and prints it.
    assert done.returncode == 0 and f"Destination: {root}\n" in done.stdout and path.read_bytes() == current
    assert "Sync complete." in done.stdout
    _write_results_withdrawal(client)
    assert _run(client).returncode == 0 and verify(root, ASSAY) and path.read_bytes() == current
    stopped = _run(client, *named)
    assert stopped.returncode and "results package withdrawn" in stopped.stderr and not path.exists()


def test_recall_removes_current_report_even_if_selector_is_lost(fake_genome_sync, delivery_bytes, tmp_path):
    from test_reader_evidence import report

    client, root = fake_genome_sync, fake_genome_sync.destination
    package(client, delivery_bytes, 1, extra=report(tmp_path))
    sync(client)
    path = root / "results/donor_report.txt"
    assert path.is_file()
    (root / SELECTOR).unlink()
    notice = _write_results_withdrawal(client)
    assert _sync_results(client).returncode
    assert notice in load(root / HISTORY)["withdrawals"].values()
    assert not path.exists()


def test_paired_vector_and_unselected_lab(active, delivery_bytes):
    from test_sync_integration import _run

    client, root = active, active.destination
    second = remote(client, "paired")
    package(
        client,
        make_delivery(root.parent / "pair", "paired", paired=True),
        1,
        assay="paired",
    )
    sync(client)
    both = _manifest(client)
    assert set(both["active_results"]) == {ASSAY, "paired"}
    guide = (root / "START_HERE.md").read_text()
    assert all(f"Active assay `{name}`" in guide for name in both["active_results"])
    assert "does not prove sample identity or merge" in guide
    assert "labs/" not in guide
    assert "No `labs/` folder is delivered here for:" not in guide
    lab = _run(client, "--dest", str(root), "--yes", "--only", "lab", client.donor)
    assert lab.returncode == 0, lab.stderr + lab.stdout
    assert _manifest(client)["active_results"] == both["active_results"]
    guide = (root / "START_HERE.md").read_text()
    assert f"](labs/{ASSAY}/)" in guide and "labs/paired/" not in guide
    assert "No `labs/` folder is delivered here for: paired." in guide
    before = (root / SELECTOR).read_bytes()
    with Reader(root, "paired") as reader:
        shutil.rmtree(second)
        package(client, delivery_bytes, 2)
        sync(client, fail="roll back active assays")
        with pytest.raises(SnapshotStaleWithdrawn, match="update not verified"):
            reader.query("SELECT generation FROM snapshot_info")
        notice = _write_results_withdrawal(client, plan_sha256=plan(1))
        currency = remote(client) / "_currency.json"
        currency.write_bytes(encode(dict(load(currency), notices={sha(encode(notice, wire=True)): notice})))
        (remote(client) / "_WITHDRAWN.json").unlink()
        sync(client, fail="roll back active assays")
        assert (root / SELECTOR).read_bytes() == before
        with pytest.raises(SnapshotStaleWithdrawn):
            reader.query("SELECT 1")


def test_protected_paths_and_empty_dry_run(fake_genome_sync, delivery_bytes):
    client, root = fake_genome_sync, fake_genome_sync.destination
    package(client, delivery_bytes, 1)
    sync(client, "--dry-run")
    assert not root.exists() and not Path(client.environment["XDG_STATE_HOME"]).exists()
    donor = remote(client).parents[1]
    for path in [
        f"{BASE}/.lock",
        ".Genome-Manifest.json",
        ".genome-withdrawals.json",
        "Start_Here.md",
        "_Retained/foreign",
        f"results/{ASSAY}/.genome-state/stage",
        f"results/{ASSAY}/v6/*.parquet",
    ]:
        item = donor / path
        item.parent.mkdir(parents=True, exist_ok=True)
        item.write_bytes(b"wrong")
        sync(client, "--dry-run", fail="path")
        item.unlink()
    root.mkdir()
    (root / BASE).symlink_to(donor)
    sync(client, fail="unsafe directory")
    assert not (donor / ".lock").exists()


def test_missing_runtime_refuses(fake_genome_sync, delivery_bytes, tmp_path):
    import subprocess
    import sys

    client = fake_genome_sync
    package(client, delivery_bytes, 1)
    bare = tmp_path / "bare"
    subprocess.run([sys.executable, "-m", "venv", "--without-pip", bare], check=True)
    script = Path(__file__).parents[1] / "src/genome_sync/download-genome.sh"
    result = subprocess.run(
        [
            "bash",
            script,
            "--dest",
            client.destination,
            "--yes",
            "--only",
            "results",
            client.donor,
        ],
        env={**client.environment, **SETUP_KEYS, "GENOME_SYNC_PYTHON": str(bare / "bin/python")},
        text=True,
        capture_output=True,
        check=False,
    )
    assert result.returncode and "runtime unavailable" in result.stderr
    assert "Traceback" not in result.stderr
    assert not (client.destination / SELECTOR).exists()


def test_superseded_formats_refused(active):
    root = active.destination
    descriptor = _manifest(active)
    descriptor["schema"] = 7
    (root / SELECTOR).write_bytes(encode(descriptor))
    with pytest.raises(Refused):
        verify(root, ASSAY)
    with pytest.raises(Refused):
        rebind(root)


def test_strict_paths():
    from genome_sync.storage import decode, distinct, remote_path

    for path in ("../a", "/abs", "a//b", "x/./z", "results/a/.genome-state/foo", "x\\y", "v6/k/[1]"):
        with pytest.raises(Refused):
            remote_path(path)
    with pytest.raises(Refused):
        distinct(["A/results/a", "a/results/b"])
    for data in ('{"a":1,"a":2}', '{"value":NaN}', '{"value":1e999}'):
        with pytest.raises(Refused):
            decode(data)


def test_native_signature_and_binding(delivery_bytes):
    from genome_sync.activation import inner

    obj, meta, _ = delivery_bytes
    _, body = signed(obj, dict(meta, generation=1))
    raw = encode(body)
    inner(raw, "tester", SAMPLE)
    for field, change in [
        ("schema", "genome-engine/v5-split/3"),
        ("generation", 2),
        ("withdrawals", recalls(delivery_bytes)),
        ("e_kernel.proof.signature_hex", "0" * 128),
        ("e_kernel.install_public_key", "0" * 64),
        ("e_kernel.install.store_digest", "0" * 64),
        ("e_kernel.manifest.files.START_HERE.md", "0" * 64),
        ("e_kernel.install.manifest_signed_tables", []),
        ("database.file", "answers.duckdb"),
    ]:
        doc = json.loads(raw)
        parts = field.split(".", 3)
        dest = doc
        for k in parts[:-1]:
            dest = dest[k]
        dest[parts[-1]] = change
        with pytest.raises(Refused):
            inner(encode(doc), "tester", SAMPLE)
    # Tampering a single signed table digest inside e_kernel.install breaks Ed25519 signature verification.
    doc = json.loads(raw)
    doc["e_kernel"]["install"]["manifest_signed_tables"][0]["canonical_rows_sha256"] = "0" * 64
    with pytest.raises(Refused):
        inner(encode(doc), "tester", SAMPLE)


def test_ledger_and_lease_barriers(active, delivery_bytes):
    import fcntl

    from genome_sync.activation import open_store
    from genome_sync.storage import lock

    root = active.destination
    store = open_store(root)
    with Reader(root, ASSAY) as reader, pytest.raises(BlockingIOError):
        lock(reader._pins[ASSAY].folder / ".reader.lock", fcntl.LOCK_EX | fcntl.LOCK_NB)
    obj, meta, claim = delivery_bytes
    updated = recalls(delivery_bytes)
    package(active, (obj, dict(meta, withdrawals=updated), claim), 2, currency={"withdrawals": updated})
    sync(active)
    before = (root / BASE / JOURNAL).read_bytes()
    conflict = dict(recalls(delivery_bytes), entries={delivery_bytes[2]: "changed reason"})
    package(active, delivery_bytes, 3, currency={"withdrawals": conflict})
    sync(active, fail="rollback")
    assert store.path.read_bytes() == before
    with store.writer(), pytest.raises(BlockingIOError):
        lock(store.base / ".lock", fcntl.LOCK_EX | fcntl.LOCK_NB)
    store.pending.write_bytes(b"{}")
    with pytest.raises(Refused, match="pending"):
        recover(root)
    with pytest.raises(SnapshotStaleWithdrawn):
        verify(root, ASSAY)
    store.pending.unlink()
    store.path.write_bytes(before[:-1])
    sync(active, fail="torn")
    with pytest.raises(Refused, match="torn"):
        verify(root, ASSAY)


def test_late_currency_and_protected_selector(active, delivery_bytes, tmp_path):
    client, root = active, active.destination
    prior = (root / SELECTOR).read_bytes()
    record = _manifest(client)["active_results"][ASSAY]
    guide = (root / "START_HERE.md").read_text()
    assert record["local_path"] in guide and "genome_sync.reader.Reader" in guide
    for asset in ("AGENTS.md", "CLAUDE.md", "README.md", "TOC.md"):
        assert not (root / asset).exists()
    invalid = json.loads(prior)
    invalid["files"][BASE + "/" + JOURNAL] = next(iter(invalid["files"].values()))
    journal = root / BASE / JOURNAL
    unchanged = journal.read_bytes()
    (root / SELECTOR).write_bytes(encode(invalid))
    sync(client, "--prune", fail="reserved")
    assert journal.read_bytes() == unchanged
    (root / SELECTOR).write_bytes(prior)
    package(client, delivery_bytes, 2)
    late = tmp_path / "currency.json"
    late.write_bytes(encode(dict(load(remote(client) / "_currency.json"), minimum_generation=3)))
    sync(
        client,
        fail="changed during download",
        environment={
            **client.environment,
            "FAKE_B2_CURRENCY_ON_RESULT_DOWNLOAD": str(late),
        },
    )
    assert (root / SELECTOR).read_bytes() == prior
    with pytest.raises(SnapshotStaleWithdrawn, match="minimum"):
        verify(root, ASSAY)


def test_concurrent_recapture_during_stalled_payload(active, delivery_bytes, b2_pause):
    root = active.destination
    package(active, delivery_bytes, 2)
    command = [
        active.command,
        "--dest",
        root,
        "--only",
        "results",
        "--yes",
        active.donor,
    ]
    path, paused = b2_pause
    with (
        Reader(root, ASSAY) as reader,
        subprocess.Popen(
            command,
            env={**active.environment, **SETUP_KEYS, "FAKE_B2_STALL": path},
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        ) as first,
    ):
        with paused():
            notice = _write_results_withdrawal(active, plan_sha256=plan(1))
            # Make the second sync terminate immediately after observing controls.
            sibling = remote(active, "z")
            sibling.mkdir()
            (sibling / "_currency.json").write_bytes(b"{}")
            second = subprocess.run(
                command,
                env={**active.environment, **SETUP_KEYS},
                capture_output=True,
                timeout=12,
                check=False,
            )
            assert second.returncode and b"withdrawal control error" in second.stderr
            assert first.poll() is None
            assert notice in load(root / HISTORY)["withdrawals"].values()
            with pytest.raises(SnapshotStaleWithdrawn):
                reader.query("SELECT 1")
        first.communicate(timeout=30)
        assert first.returncode


def test_interrupt_fetching_sibling(active, delivery_bytes):
    from genome_sync.activation import BUCKET
    from genome_sync.controls import observe

    root = active.destination
    package(active, delivery_bytes, 2, currency={"withdrawals": recalls(delivery_bytes)})
    first = f"results/{ASSAY}/_currency.json"

    def fetch(rel):
        if rel == first:
            return (remote(active) / "_currency.json").read_bytes()
        raise KeyboardInterrupt

    with Reader(root, ASSAY) as reader:
        with pytest.raises(KeyboardInterrupt):
            observe(
                root,
                active.donor,
                BUCKET,
                [first, "results/z/_currency.json"],
                fetch,
                dry=False,
                results=True,
            )
        assert load(root / BASE / ASSAY / "withdrawals.json")["entries"] == recalls(delivery_bytes)["entries"]
        with pytest.raises(SnapshotStaleWithdrawn):
            reader.query("SELECT 1")


@pytest.mark.parametrize("bad", ["as_of", "corrections", "reason", "target"])
def test_salvage_independent_denials(active, delivery_bytes, bad):
    root = active.destination
    claims = recalls(delivery_bytes)
    if bad == "as_of":
        claims["as_of"] = "2026-01-02"
    elif bad == "corrections":
        claims["corrections"] = {"a/b@new": {"a/b@unknown": "reviewed"}}
    elif bad == "reason":
        claims["entries"][delivery_bytes[2]] = "bad\nreason"
    else:
        claims["entries"]["not-a-target"] = "bad"
    package(active, delivery_bytes, 2, currency={"withdrawals": claims})
    sync(active, fail="withdrawal control")
    entries = load(root / BASE / ASSAY / "withdrawals.json")["entries"]
    assert entries == {delivery_bytes[2]: "bad reason" if bad == "reason" else "recalled"}
    with pytest.raises(SnapshotStaleWithdrawn):
        Reader(root, ASSAY)


def test_bootstrap_and_interrupted_first_install(fake_genome_sync, delivery_bytes):
    client, root = fake_genome_sync, fake_genome_sync.destination
    (root / BASE).mkdir(parents=True)
    (root / ".DS_Store").touch()
    recover(root)
    package(client, delivery_bytes, 1, compress=True)
    sync(
        client,
        fail="Download failed",
        environment={
            **client.environment,
            "FAKE_B2_FAIL_DOWNLOAD_SUFFIX": f"v6/{DB}.zst",
        },
    )
    candidate = load(root / BASE / ASSAY / "candidate.json")["install_id"]
    partial = root / "results" / ASSAY / candidate / "AGENTS.md"
    assert partial.exists() and not (root / SELECTOR).exists()
    original = partial.stat()
    sync(
        client,
        environment={**client.environment, "FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "AGENTS.md"},
    )
    assert _manifest(client)["active_results"][ASSAY]["install_id"] == candidate
    assert os.path.samestat(original, partial.stat())
    assert verify(root, ASSAY)["generation"] == 1


@pytest.mark.parametrize("name", ["START_HERE.md", "results/donor_report.txt", "notes.txt"])
@pytest.mark.parametrize("section", ["lab", "results"])
def test_first_install_stops_before_a_file_that_it_does_not_own(fake_genome_sync, delivery_bytes, name, section):
    client, root = fake_genome_sync, fake_genome_sync.destination
    package(client, delivery_bytes, 1)
    (root / name).parent.mkdir(parents=True)
    (root / name).write_bytes(b"mine")
    output = sync(client, "--only", section, fail=f"{name} was in this folder before genome-sync")
    assert "Nothing was changed." in output and "Traceback" not in output
    assert [path for path in root.rglob("*") if path.is_file()] == [root / name]
    assert (root / name).read_bytes() == b"mine"
    (root / name).rename(root.parent / "kept")
    sync(client, "--only", section)


def test_first_install_collection_lab_and_sample_retry(fake_genome_sync, delivery_bytes):
    from test_sync_integration import _run

    client, root = fake_genome_sync, fake_genome_sync.destination
    package(client, delivery_bytes, 1, currency={"sample_id": "typo"})
    sync(client, fail="currency sample mismatch")
    package(client, delivery_bytes, 1)
    sync(
        client,
        fail="Download failed",
        environment={
            **client.environment,
            "FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "stage_a/result.tsv",
        },
    )
    orphan = next((root / "results" / ASSAY).iterdir())
    assert not (root / SELECTOR).exists()
    package(client, delivery_bytes, 2)
    sync(
        client,
        fail="Download failed",
        environment={
            **client.environment,
            "FAKE_B2_FAIL_DOWNLOAD_SUFFIX": "stage_a/result.tsv",
        },
    )
    assert not orphan.exists()
    orphan = next((root / "results" / ASSAY).iterdir())
    assert not collect(root) and not orphan.exists()
    result = _run(client, "--dest", str(root), "--yes", "--only", "lab", client.donor)
    assert result.returncode == 0, result.stderr
    assert _manifest(client)["schema"] == 8 and not _manifest(client)["active_results"]
    sync(client)
    assert verify(root, ASSAY)["sample_id"] == SAMPLE


def test_noop_finder_receipt_and_corrupt_repair(active):

    root = active.destination
    prior = _manifest(active)
    record = prior["active_results"][ASSAY]
    folder = target(root, ASSAY, record)
    old = load(folder / "install.json")
    assert old["schema"] == INSTALL
    assert old["root"] == folder.as_uri() and len(old["journal_sha256"]) == 64
    assert old["binding"] == sha(
        encode([str(folder.parent.parent), old["withdrawals"]]) + (folder / MANIFEST).read_bytes()
    )
    bundle = root / record["local_path"]
    for path in (bundle / "v6", folder, bundle.parent.parent, folder.parent):
        (path / ".DS_Store").touch()
    assert not collect(root)
    assert verify(root, ASSAY)["generation"] == 1
    guide = root / "START_HERE.md"
    guide.write_text("old guide")
    sync(active)
    assert all(term in guide.read_text() for term in ("Reader.query", "status", "revoked"))
    assert _manifest(active)["active_results"] == prior["active_results"]
    assert not _manifest(active)["retained_files"] and not (root / "_retained").exists()
    bad = next((bundle / "v6").rglob("*.parquet"))
    bad.chmod(0o600)
    bad.write_bytes(b"corrupt")
    # A parseable but damaged outer manifest must also enter the repair path.
    (bundle / MANIFEST).chmod(0o600)
    (bundle / MANIFEST).write_bytes(b"{}")
    sync(active)
    repaired = _manifest(active)["active_results"][ASSAY]
    assert repaired["install_id"] != record["install_id"]
    assert verify(root, ASSAY)["generation"] == 1
    assert load(target(root, ASSAY, repaired) / "install.json")["sequence"] > old["sequence"]


def test_tombstone_retires_only_its_own_stream(active, delivery_bytes, tmp_path):
    root = active.destination
    package(active, make_delivery(tmp_path / "other", "other"), 1, assay="other")
    sync(active)
    with Reader(root, ASSAY) as independent, Reader(root, "other") as withdrawn:
        second = remote(active, "other")
        item = _write_results_withdrawal(active, assay_id="other")
        (remote(active) / "_WITHDRAWN.json").unlink()
        shutil.rmtree(second)
        second.mkdir()
        _write_notice_file(second, item)
        sync(active)
        assert set(_manifest(active)["active_results"]) == {ASSAY}
        assert independent.query("SELECT 1 AS n") == [{"n": 1}]
        with pytest.raises(SnapshotStaleWithdrawn):
            withdrawn.query("SELECT 1")
        with pytest.raises(SnapshotStaleWithdrawn):
            Reader(root, "other")
        shutil.rmtree(second)
        package(active, delivery_bytes, 2)
        sync(active)
        assert verify(root, ASSAY)["generation"] == 2
        assert independent.query("SELECT val FROM claims") == [{"val": 7}]
        assert item in load(root / HISTORY)["withdrawals"].values()


def test_rule_only_update_and_gc_high_water(active, tmp_path):
    root = active.destination
    log = tmp_path / "b2.log"
    updated = make_delivery(tmp_path / "updated", rule="pilot-4")
    package(active, updated, 2, publication=1)
    # Simulate a sealed orphan that consumed a sequence but never committed.
    old = _manifest(active)["active_results"][ASSAY]
    installed = target(root, ASSAY, old)
    orphan = installed.parent / ("a" * 32)
    orphan.mkdir()
    shutil.copy2(installed / MANIFEST, orphan / MANIFEST)
    (orphan / ".reader.lock").touch()
    (orphan / "install.json").write_bytes(
        encode(dict(load(installed / "install.json"), sequence=100, root=orphan.as_uri()))
    )
    (root / BASE / "sequence.json").write_text("100")
    assert not collect(root) and not orphan.exists()
    sync(active, environment={**active.environment, "FAKE_B2_DOWNLOAD_LOG": str(log)})
    current = _manifest(active)["active_results"][ASSAY]
    assert load(target(root, ASSAY, current) / "install.json")["sequence"] == 101
    assert verify(root, ASSAY)["plan_sha256"] == plan(1)
    assert old["identity"]["manifest_sha256"] != current["identity"]["manifest_sha256"]
    assert [
        x.split("/v6/")[1] for x in log.read_text().splitlines() if "/v6/" in x and not x.endswith("manifest.json")
    ] == [DB]


def test_manifest_decode_limit(monkeypatch):
    from genome_sync import controls
    from genome_sync.transport import zstd

    monkeypatch.setattr(controls, "CONTROL_LIMIT", 1024)
    raw = zstd.compress(b"x" * 2048)
    expected = {"v6/manifest.json.zst": (len(raw), sha(raw))}
    for size in (1024, 1025):
        fetched = []
        with pytest.raises(Refused, match="limit"):
            controls.preflight(
                {},
                {},
                ASSAY,
                {},
                "",
                expected,
                {"v6/manifest.json.zst": ("v6/manifest.json", size, sha(b"x" * size))},
                lambda rel, fetched=fetched: fetched.append(rel) or raw,
            )
        assert bool(fetched) == (size == 1024)


@pytest.mark.parametrize("bad", ["reason", "timestamp", "replacement", "digest", "sample"])
def test_notice_denies_plan_despite_secondary_error(active, bad):
    from genome_sync.journal import retired, veto

    root = active.destination
    notice = _write_results_withdrawal(active)
    results = remote(active)
    if bad == "digest":
        (results / "_WITHDRAWN.json").unlink()
        path = remote(active) / "_currency.json"
        path.write_bytes(encode(dict(load(path), notices={"0" * 64: notice})))
    else:
        if bad == "reason":
            notice["reason"] = "Contaminated, see\u00a0LIMS-42"
        elif bad == "timestamp":
            notice["withdrawn_at"] = "yesterday"
        elif bad == "sample":
            notice["sample_id"] = "different"
        else:
            del notice["replacement_plan_sha256"]
        _write_notice_file(results, notice)
    with Reader(root, ASSAY) as pinned:
        sync(active, fail="withdrawal control error")
        state = json.loads((root / BASE / JOURNAL).read_bytes().splitlines()[-1])["ledger"]
        with pytest.raises(SnapshotStaleWithdrawn):
            veto(state, ASSAY, plan(1))
        assert ASSAY not in retired(state)
        with pytest.raises(SnapshotStaleWithdrawn):
            pinned.query("SELECT 1")
    recover(root)
    with pytest.raises(SnapshotStaleWithdrawn):
        Reader(root, ASSAY)


def test_corrected_salvaged_claim_rebinds(active, delivery_bytes):
    root = active.destination
    target_id = delivery_bytes[2]
    claims = recalls(delivery_bytes)
    claims["entries"][target_id] = "contam\u200binated"
    package(active, delivery_bytes, 2, currency={"withdrawals": claims})
    sync(active, fail="withdrawal control")
    with pytest.raises(SnapshotStaleWithdrawn):
        Reader(root, ASSAY)
    claims["entries"][target_id] = "contaminated"
    objects, manifest, claim = delivery_bytes
    corrected = (objects, dict(manifest, withdrawals=claims), claim)
    package(active, corrected, 2, currency={"withdrawals": claims})
    sync(active)
    assert load(root / BASE / ASSAY / "withdrawals.json")["entries"] == claims["entries"]
    with Reader(root, ASSAY) as reader:
        assert reader.query("SELECT status AS s, val AS v FROM claims") == [{"s": "refused", "v": None}]


def test_resume_default_first_install(fake_genome_sync, delivery_bytes):
    from dataclasses import replace

    client, root = fake_genome_sync, fake_genome_sync.destination
    _write_lab_snapshot(
        remote(client).parents[2],
        client.donor,
        {f"labs/{ASSAY}/x.bam": b"lab", f"labs/{ASSAY}/z.bam": b"later"},
    )
    package(client, delivery_bytes, 1)
    args = ["--dest", str(root), "--yes", "--jobs", "1", client.donor]
    interrupted = replace(
        client,
        environment={**client.environment, "FAKE_B2_FAIL_DOWNLOAD_SUFFIX": f"labs/{ASSAY}/z.bam"},
    )
    failed = _run(interrupted, *args)
    assert failed.returncode and "Download failed" in failed.stdout + failed.stderr
    assert not (root / SELECTOR).exists()
    assert (root / "labs" / ASSAY / "x.bam").read_bytes() == b"lab"
    install = load(root / BASE / ASSAY / "candidate.json")["install_id"]
    result = _run(client, *args)
    assert result.returncode == 0, result.stderr
    assert _manifest(client)["active_results"][ASSAY]["install_id"] == install
    assert verify(root, ASSAY)["generation"] == 1


@pytest.mark.parametrize("event", ["superseded", "minimum", "withdrawn"])
def test_moved_store_can_replace_denied_plan(active, delivery_bytes, event):
    from dataclasses import replace

    root = active.destination.rename(active.destination.with_name("moved"))
    client = replace(active, destination=root)
    before = (root / SELECTOR).read_bytes()
    package(
        client,
        delivery_bytes,
        2,
        currency={"minimum_generation": 2 if event == "minimum" else 0},
    )
    if event != "minimum":
        _write_results_withdrawal(
            client,
            status=event,
            plan_sha256=plan(1),
            replacement_plan_sha256=plan(2) if event == "superseded" else "",
        )
    marker = remote(client) / MARKER
    original = marker.read_bytes()
    marker.write_bytes(b"{")
    assert _sync_results(client).returncode
    assert (root / SELECTOR).read_bytes() == before
    with pytest.raises(Refused):
        Reader(root, ASSAY)
    with pytest.raises(SnapshotStaleWithdrawn):
        rebind(root)
    marker.write_bytes(original)
    sync(client, environment={**client.environment, "FAKE_B2_FAIL_DOWNLOAD_SUFFIX": DB})
    assert _manifest(client)["location"] == str(root)
    assert verify(root, ASSAY)["plan_sha256"] == plan(2)


@pytest.mark.parametrize("bad", ["alias", "space"])
def test_unselected_lab_names_do_not_block_results(fake_genome_sync, delivery_bytes, bad):
    client = fake_genome_sync
    package(client, delivery_bytes, 1)
    names = ["Reads/x", "reads/y"] if bad == "alias" else ["Reads\u00a0one/x"]
    client.environment["FAKE_B2_EXTRA_ROWS"] = json.dumps(
        [{"fileName": f"{client.donor}/labs/{ASSAY}/{name}", "size": 1} for name in names]
    )
    sync(client)
    result = _run(
        client,
        "--dest",
        str(client.destination),
        "--only",
        "lab",
        "--yes",
        client.donor,
    )
    assert result.returncode and ("case alias" if bad == "alias" else "noncanonical") in result.stderr


def test_collection_survives_interruption_before_lease_removal(active, monkeypatch):
    from genome_sync.activation import LEASE, RECEIPT

    root = active.destination
    record = _manifest(active)["active_results"][ASSAY]
    source = target(root, ASSAY, record)
    orphan = source.with_name("f" * 32)
    shutil.copytree(source, orphan)
    # Give this sealed but unselected generation its own valid sequence.
    counter = root / BASE / "sequence.json"
    next_id = load(counter) + 1
    counter.write_bytes(encode(next_id))
    receipt = orphan / RECEIPT
    receipt.chmod(0o600)
    receipt.write_bytes(encode(dict(load(receipt), sequence=next_id, root=orphan.as_uri())))
    unlink = os.unlink

    def interrupt(name, *args, **kwargs):
        if name == LEASE:
            assert list(orphan.iterdir()) == [orphan / LEASE]
            raise InterruptedError("interrupted cleanup")
        return unlink(name, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(os, "unlink", interrupt)
        with pytest.raises(InterruptedError, match="cleanup"):
            collect(root)
    assert (orphan / LEASE).exists() and not receipt.exists()
    assert not collect(root) and not orphan.exists()
    assert verify(root, ASSAY)["generation"] == 1


def test_fullfsync_unsupported_fallback_only(monkeypatch):
    import errno
    from unittest.mock import Mock

    from genome_sync import storage

    with monkeypatch.context() as patch:
        patch.setattr(storage.sys, "platform", "darwin")
        patch.setattr(storage.fcntl, "F_FULLFSYNC", 51, raising=False)
        full = Mock()
        fallback = Mock()
        patch.setattr(storage.fcntl, "fcntl", full)
        patch.setattr(storage.os, "fsync", fallback)
        storage.sync(9)
        full.assert_called_once_with(9, 51)
        fallback.assert_not_called()
        for code in {errno.ENOTSUP, errno.EOPNOTSUPP, errno.ENOTTY, errno.EINVAL}:
            full.side_effect = OSError(code, "unsupported")
            storage.sync(9)
            fallback.assert_called_once_with(9)
            fallback.reset_mock()
        for code in (errno.EIO, errno.EPERM):
            full.side_effect = OSError(code, "write failed")
            with pytest.raises(OSError) as error:
                storage.sync(9)
            assert error.value.errno == code
            fallback.assert_not_called()


def test_sample_mismatch_preserves_enrolled_claim_denial(active, delivery_bytes):
    root = active.destination
    claims = recalls(delivery_bytes)
    package(
        active,
        delivery_bytes,
        2,
        currency={"sample_id": "other", "withdrawals": claims},
    )
    with Reader(root, ASSAY) as reader:
        sync(active, fail="sample mismatch")
        assert load(root / BASE / ASSAY / "withdrawals.json")["entries"] == claims["entries"]
        with pytest.raises(SnapshotStaleWithdrawn):
            reader.query("SELECT 1")
    state = json.loads((root / BASE / JOURNAL).read_bytes().splitlines()[-1])["ledger"]
    assert state["streams"][ASSAY]["sample_id"] == SAMPLE
    with pytest.raises(SnapshotStaleWithdrawn):
        Reader(root, ASSAY)


@pytest.mark.parametrize("saved", [None, b"short", b"stale"])
def test_first_download_with_new_long_reads(fake_genome_sync, tmp_path, saved):
    from dataclasses import replace

    client = fake_genome_sync
    root = client.destination
    short, long = "labs/shortread/reads.cram", "labs/longread/reads.bam"
    if saved is not None:
        (root / short).parent.mkdir(parents=True)
        (root / short).write_bytes(saved)
    remote_root = Path(client.environment["FAKE_B2_ROOT"])
    _write_lab_snapshot(remote_root, client.donor, {short: b"short"})
    _write_lab_snapshot(remote_root, client.donor, {long: b"new"}, assay="longread")
    package(client, make_delivery(tmp_path / "sr"), 1, compress=True)
    package(client, make_delivery(tmp_path / "lr", "longread", paired=True), 1, assay="longread", compress=True)
    log = tmp_path / "download.log"
    client = replace(client, environment={**client.environment, "FAKE_B2_DOWNLOAD_LOG": str(log)})
    result = _run(client, "--dest", str(root), "--yes", client.donor)
    if saved == b"stale":  # A first download replaces no file that it did not write.
        assert result.returncode and f"{short} is already in this folder with other contents" in result.stdout
        assert (root / short).read_bytes() == saved and "/reads." not in log.read_text()
        (root / short).unlink()
        result = _run(client, "--dest", str(root), "--yes", client.donor)
    assert result.returncode == 0, result.stderr + result.stdout
    assert (root / short).read_bytes() == b"short"
    assert (root / long).read_bytes() == b"new"
    downloads = log.read_text()
    guide = (root / "START_HERE.md").read_text()
    assert long in downloads
    assert (short in downloads) == (saved != b"short")
    assert "No `labs/` folder is delivered here for:" not in guide
    for assay in (ASSAY, "longread"):
        assert f"](labs/{assay}/)" in guide
        assert verify(root, assay)["generation"] == 1
        assert f"results/{assay}/v6/{DB}.zst" in downloads


def test_zstd_stream_bounds_and_unsupported_skippable_frame():
    from io import BytesIO

    from genome_sync.transport import decode_frame, zstd

    for data in (b"", bytes(4 << 20)):
        frame = zstd.compress(data, level=1)
        chunks = list(decode_frame(BytesIO(frame), len(data)))
        assert b"".join(chunks) == data
        assert all(len(chunk) <= 1 << 20 for chunk in chunks)
        with pytest.raises(Refused, match="truncated"):
            list(decode_frame(BytesIO(frame[:-1]), len(data)))
    with pytest.raises(Refused, match="missing frame header"):
        list(decode_frame(BytesIO(b"\x50\x2a\x4d\x18\x00\x00\x00\x00"), 0))


def test_install_v5_rejects_raw_paths_and_older_records(delivery_bytes):
    from genome_sync.native import inner

    objects, manifest, _ = delivery_bytes
    _, body = signed(objects, dict(manifest, generation=1))
    raw = encode(body)
    assert b"/compiler/" not in raw
    parsed, _ = inner(raw, "tester", SAMPLE)
    install = parsed["e_kernel"]["install"]
    assert install["schema"] == KERNEL_INSTALL_SCHEMA
    assert "install_root" not in install and "root" not in install

    key = Ed25519PrivateKey.from_private_bytes(bytes(range(32)))

    def resign(mutated_install, domain=DOMAIN):
        copy = deepcopy(body)
        copy["e_kernel"]["install"] = mutated_install
        digest = sha(encode(mutated_install, wire=True))
        sig = key.sign(domain + encode(["test", digest], wire=True)).hex()
        copy["e_kernel"]["proof"] = {"key_id": "test", "sha256": digest, "signature_hex": sig}
        return encode(copy)

    # Old v4 shape (with answers_sha256) and old signature domain are both refused.
    v4_install = {k: v for k, v in install.items() if k != "manifest_signed_tables"} | {
        "schema": "v6/install/4",
        "answers_sha256": body["database"]["sha256"],
    }
    with pytest.raises(Refused):
        inner(resign(v4_install, b"genome-engine/v6/ekernel-install/4\x00"), "tester", SAMPLE)
    with pytest.raises(Refused):
        inner(resign(v4_install), "tester", SAMPLE)
    with pytest.raises(Refused):
        inner(resign(install, b"genome-engine/v6/ekernel-install/4\x00"), "tester", SAMPLE)
    with pytest.raises(Refused):
        inner(resign(install | {"install_root_sha256": "/Users/mac/build"}), "tester", SAMPLE)


@pytest.mark.parametrize(
    "tables",
    [
        (),
        ("caller_sv",),
        ("caller_sv", "caller_sv_genes"),
        ("caller_sv", "caller_sv_pairs", "caller_sv_genes"),
    ],
    ids=["none", "sv-only", "sv-and-genes", "all-three"],
)
def test_start_page_obeys_r2_a4_for_labs_catalog_and_sv_tables(fake_genome_sync, tmp_path, tables):
    from test_reader_evidence import report

    client = fake_genome_sync
    extra_sql = "; ".join(
        f"CREATE TABLE {name} (x INTEGER, evidence_tier VARCHAR)" for name in tables
    ) or None
    fixture = make_delivery(tmp_path / "kernel", extra_sql=extra_sql)
    files = report(tmp_path)
    package(client, fixture, 1, extra=files)
    result = _run(client, "--dest", str(client.destination), "--yes", client.donor)
    assert result.returncode == 0, result.stderr + result.stdout

    start = (client.destination / "START_HERE.md").read_text()
    report_head = (client.destination / "results/donor_report.txt").read_text().split("\n\n")[0]
    assert not re.search(r"genome-sync local verify(?! \S+ \S+`)", start)
    assert not re.search(r"genome-sync local verify(?! \S+ \S+`)", report_head)
    assert "(labs/shortread/)" in start
    assert "lab_manifest.json" in start
    assert "The original reads and the laboratory's calls" in start
    assert "in the `docs/reader/EVIDENCE.md` entry in `sources.tsv` for its contents" in start
    assert "in `docs/reader/EVIDENCE.md` for" not in start
    assert "No `labs/` folder is delivered here for:" not in start
    assert f"v6/{DB})" in start
    assert "disabled_optimizers" in start and "--catalog" not in start
    for name in ("caller_sv", "caller_sv_pairs", "caller_sv_genes"):
        assert (name in start) == (name in tables), (name, tables)
    if "caller_sv_pairs" in tables or "caller_sv_genes" in tables:
        assert "no independent confirmation" in start
    else:
        assert "no independent confirmation" not in start


def _sources_with_evidence(files, evidence_bytes=None):
    report_hash = next(entry["sha256"] for entry, _ in files if entry["path"] == "donor_report.txt")
    rows = [
        "identifier\ttitle\tlink\tjoin_kind\tjoin_key\tsupports\tlocal_file\tsha256\tcheck\twarning\tinput_sha256",
        f"donor_report.txt\treport\tdonor_report.txt\treport\t{report_hash}\treading list\tabsent\t\tabsent\t\t{report_hash}",
    ]
    companions = {"missing.txt": b""}
    if evidence_bytes is None:
        rows.append("docs/reader/EVIDENCE.md\tguide\thttps://example.org/EVIDENCE.md\ttable\tx\tdoc\tabsent\t\tabsent\t\t")
        companions["missing.txt"] = b"docs/reader/EVIDENCE.md\n"
        path = None
    else:
        digest = sha(evidence_bytes)
        path = f"sources/documents/{digest}/EVIDENCE.md"
        rows.append(
            f"docs/reader/EVIDENCE.md\tguide\t../../../{path}\ttable\tx\tdoc\t{path}\t{digest}\tdocument\t\t{digest}"
        )
        companions[path] = evidence_bytes
    companions["sources.tsv"] = ("\n".join(rows) + "\n").encode()
    return companions, path


def test_start_page_links_evidence_without_lab_files(fake_genome_sync, delivery_bytes, tmp_path):
    from test_reader_evidence import report

    client = fake_genome_sync
    files = report(tmp_path)
    companions, path = _sources_with_evidence(files, b"# Evidence\n")
    package(client, delivery_bytes, 1, extra=files + [_encoded(k, v) for k, v in companions.items()])
    sync(client)
    guide = (client.destination / "START_HERE.md").read_text()
    assert not (client.destination / "labs").exists()
    assert f"[EVIDENCE.md]({path})" in guide and "Lab files for" not in guide
    assert "## What this folder leaves open for every person" in guide
    assert "small changes in coding and splice regions" in guide
    assert "Only the listed genes" in guide and "Family history keeps its weight" in guide
    assert "HLA types, marker gaps and repeat sizes" in guide


def test_start_page_links_verified_evidence_guide_and_notes_missing_labs(fake_genome_sync, tmp_path):
    from test_reader_evidence import report

    client = fake_genome_sync
    root = client.destination

    sr_rep, lr_rep = tmp_path / "sr-rep", tmp_path / "lr-rep"
    sr_rep.mkdir()
    lr_rep.mkdir()
    sr_files = report(sr_rep)
    sr_comp, sr_guide = _sources_with_evidence(sr_files, b"# Evidence v1\n")
    package(client, make_delivery(tmp_path / "sr", ASSAY), 1, extra=sr_files + [_encoded(k, v) for k, v in sr_comp.items()])
    result = _run(client, "--dest", str(root), "--yes", client.donor)
    assert result.returncode == 0, result.stderr + result.stdout

    start = (root / "START_HERE.md").read_text()
    assert f"[EVIDENCE.md]({sr_guide}) (listed as `docs/reader/EVIDENCE.md` in `sources.tsv`)" in start
    assert (root / sr_guide).is_file()
    assert "in `docs/reader/EVIDENCE.md` for" not in start
    assert "No `labs/` folder is delivered here for:" not in start

    # Second active assay shares the same EVIDENCE.md bytes and has no labs/ folder.
    lr_files = report(lr_rep, assays=(ASSAY, "longread"))
    lr_comp, lr_guide = _sources_with_evidence(lr_files, b"# Evidence v1\n")
    assert lr_guide == sr_guide
    package(
        client,
        make_delivery(tmp_path / "lr", "longread", paired=True),
        1,
        assay="longread",
        extra=lr_files + [_encoded(k, v) for k, v in lr_comp.items()],
    )
    sync(client)
    start = (root / "START_HERE.md").read_text()
    assert f"[EVIDENCE.md]({sr_guide}) (listed as `docs/reader/EVIDENCE.md` in `sources.tsv`)" in start
    assert "No `labs/` folder is delivered here for: longread." in start

    # A newer EVIDENCE.md on longread plus a third active assay without labs/ links both verified guides
    # and lists all missing-lab assays sorted.
    lr2_comp, lr2_guide = _sources_with_evidence(lr_files, b"# Evidence v2\n")
    assert lr2_guide != sr_guide
    package(
        client,
        make_delivery(tmp_path / "lr2", "longread", paired=True),
        2,
        assay="longread",
        extra=lr_files + [_encoded(k, v) for k, v in lr2_comp.items()],
    )
    package(client, make_delivery(tmp_path / "third", "third", paired=True), 1, assay="third")
    sync(client)
    start = (root / "START_HERE.md").read_text()
    assert f"[EVIDENCE.md (longread)]({lr2_guide}) and [EVIDENCE.md ({ASSAY})]({sr_guide})" in start
    assert (root / lr2_guide).is_file() and (root / sr_guide).is_file()
    assert "No `labs/` folder is delivered here for: longread, third." in start


def test_start_page_falls_back_when_evidence_guide_is_absent(fake_genome_sync, delivery_bytes, tmp_path):
    from test_reader_evidence import report

    client = fake_genome_sync
    files = report(tmp_path)
    comp, _ = _sources_with_evidence(files, None)
    package(client, delivery_bytes, 1, extra=files + [_encoded(k, v) for k, v in comp.items()])
    result = _run(client, "--dest", str(client.destination), "--yes", client.donor)
    assert result.returncode == 0, result.stderr + result.stdout

    start = (client.destination / "START_HERE.md").read_text()
    assert "in the `docs/reader/EVIDENCE.md` entry in `sources.tsv` for its contents" in start
    assert "[EVIDENCE.md](" not in start


def test_evidence_guide_rejects_unsafe_paths_and_mismatches(tmp_path):
    from genome_sync.activation import _evidence_guide

    root = tmp_path / "store"
    base = "results/shortread/" + "a" * 32
    (root / base).mkdir(parents=True)
    header = "identifier\ttitle\tlink\tjoin_kind\tjoin_key\tsupports\tlocal_file\tsha256\tcheck\twarning\tinput_sha256\n"
    payload = b"# guide\n"
    digest = sha(payload)
    valid = f"sources/documents/{digest}/EVIDENCE.md"

    def write_table(local_file, row_sha=digest):
        raw = (
            header
            + f"docs/reader/EVIDENCE.md\tguide\t../../../{local_file}\ttable\tx\tdoc\t{local_file}\t{row_sha}\tdocument\t\t{row_sha}\n"
        ).encode()
        (root / base / "sources.tsv").write_bytes(raw)
        return {f"{base}/sources.tsv": {"sha256": sha(raw)}, local_file: {"sha256": digest}}

    # Valid regular file passes.
    target_file = root / valid
    target_file.parent.mkdir(parents=True)
    target_file.write_bytes(payload)
    assert _evidence_guide(root, write_table(valid), base) == valid

    # Traversal, outside sources/, absent, hash mismatch, markdown-breaking chars, missing file, dir, symlink all fail closed.
    bad_chars = f"sources/documents/{digest}/EVIDENCE)bad.md"
    (root / bad_chars).write_bytes(payload)
    outside = f"{base}/EVIDENCE.md"
    (root / outside).write_bytes(payload)
    for bad_path, bad_sha in (
        (f"sources/documents/{digest}/../EVIDENCE.md", digest),
        ("../EVIDENCE.md", digest),
        (outside, digest),
        ("absent", ""),
        (bad_chars, digest),
        (valid, sha(b"other")),
        (f"sources/documents/{digest}/missing.md", digest),
    ):
        assert _evidence_guide(root, write_table(bad_path, bad_sha), base) is None

    # Directory in place of regular file -> None.
    as_dir = f"sources/documents/{digest}/dir_guide.md"
    (root / as_dir).mkdir()
    assert _evidence_guide(root, write_table(as_dir), base) is None

    # Symlink in place of regular file -> None.
    as_link = f"sources/documents/{digest}/link_guide.md"
    (root / as_link).symlink_to(target_file)
    assert _evidence_guide(root, write_table(as_link), base) is None
