"""Exercise the public reader through a fresh two-assay installation."""

import duckdb
import pytest
from conftest import clone, make_fake_genome_sync, once
from test_native_activation import ASSAY, DB, make_delivery, package, sync
from test_reader_evidence import FAULTS, fault_answers, report
from test_sync_integration import _manifest, _write_results_withdrawal

from genome_sync import pair_identity
from genome_sync.reader import PairedReader, QueryRefused
from genome_sync.storage import Refused, SnapshotStaleWithdrawn, sha

LR = "longread"


def publish(client, root, name, generation=1, *, defect="", caveat=None):
    root.mkdir()
    platform = "pacbio_hifi" if name == LR else "illumina_sr"
    calls = sha(b"calls" if platform == "illumina_sr" or defect == "duplicate_calls" else b"other")
    objects, manifest, target = make_delivery(
        root / "kernel",
        name,
        platform=platform,
        calls=calls,
        caveat=caveat,
        sample_defect=defect,
    )
    folder = root / "kernel"
    with duckdb.connect(str(folder / DB)) as db:
        db.execute("""
            CREATE OR REPLACE TABLE _internal_claims AS
            SELECT * EXCLUDE (claim_id, caveat, is_withdrawn, evidence_tier), claim_id, NULL::VARCHAR AS reason,
                   '7' AS payload_json, false AS is_withdrawn, 'signed_claim' AS evidence_tier
            FROM _internal_claims
            UNION ALL
            SELECT NULL, 'refused', NULL, ?, ?, NULL, ?, 'signed_claim'
        """, ["controls.fingerprint/" + manifest["sample_id"],
              "sample_swap" if defect == "signed_swap" else "controls/identity_unverified",
              defect == "withdrawn"])
        db.execute("""
            CREATE OR REPLACE TABLE _internal_claims AS
            SELECT * EXCLUDE (evidence_tier), 'test' AS rule_class, 1 AS rule_version,
                   []::VARCHAR[] AS inputs, []::VARCHAR[] AS refused_by,
                   'test' AS evidence_kind, 'source' AS evidence_key,
                   ?::VARCHAR AS caveat, 'signed_claim' AS evidence_tier
            FROM _internal_claims
        """, [caveat])
        db.execute("CREATE OR REPLACE VIEW claims AS SELECT * FROM _internal_claims")
        db.execute("COPY claims TO ? (FORMAT PARQUET)", [str(folder / "claims.parquet")])
    objects["v6/" + DB] = (folder / DB).read_bytes()
    objects["v6/shards/claims.parquet"] = (folder / "claims.parquet").read_bytes()
    files = report(root, assays=[name], defect=defect)
    package(client, (objects, manifest, target), generation, assay=name, extra=files)


@pytest.fixture(scope="module")
def seed(seed_root):
    def build(root):
        client = make_fake_genome_sync(root)
        publish(client, root / "sr", ASSAY)
        publish(client, root / "lr", LR)
        sync(client)

    return once(seed_root, "paired", build)


@pytest.fixture
def installed(seed, fake_genome_sync):
    return clone(seed, fake_genome_sync, "results")


@pytest.fixture
def paired(installed, monkeypatch):

    # The fingerprint has separate quantitative controls. Here check when the
    # reader invokes it and whether it supplies the selected, locked databases.
    def match(db, manifests, aliases=None):
        assert manifests["sr"]["assays"][ASSAY]["platform"] == "illumina_sr"
        assert manifests["hifi"]["assays"][LR]["platform"] == "pacbio_hifi"
        assert db.execute("""
            SELECT current_setting('enable_external_access'),
                   current_setting('lock_configuration'),
                   current_setting('python_enable_replacements')
        """).fetchall() == [(False, True, False)]
        assert db.execute("""
            SELECT database_name FROM duckdb_databases() WHERE readonly ORDER BY 1
        """).fetchall() == [("hifi",), ("sr",)]
        db.execute("CREATE TEMP TABLE pair_identity AS SELECT true AS checked, 'same_donor' AS verdict")

    monkeypatch.setattr(pair_identity, "verify_pair", match)
    return installed


def test_joint_read_requires_matching_independent_samples(paired, monkeypatch):
    root = paired.destination
    guide = (root / "START_HERE.md").read_text()
    assert all(name in guide for name in ("PairedReader", "pair_scope_intervals", "pair_site_calls", "pair_screens"))
    assert "combined/answers.duckdb" not in guide
    assert all(token not in guide for token in ("joint_result", "joint_reason", "hifi_windows", "pair_repeats"))
    with PairedReader(root, sr=ASSAY, hifi=LR) as pair:
        assert pair.query("""
            SELECT s.depth AS sr_depth, h.depth AS hifi_depth,
                   a.status AS sr_status, b.status AS hifi_status, p.checked
            FROM sr.main.observations s, hifi.main.observations h,
                 sr.main.claims a, hifi.main.claims b, pair_identity p
            WHERE a.gene = ? AND a.gene = b.gene
        """, ["GENE"]) == [{"sr_depth": 12, "hifi_depth": 21,
                                "sr_status": "value", "hifi_status": "value", "checked": True}]
        for view in ("pair_screens", "pair_scope_intervals", "pair_site_calls"):
            assert pair.query(f"FROM {view}") == []
        assert fault_answers(pair.query, "sr.main.") == fault_answers(pair.query, "hifi.main.") == list(FAULTS.values())
        for bad in (
            "UPDATE sr.main.observations SET depth = 1",
            "SELECT 1; SELECT 2",
            "SELECT * FROM read_blob('START_HERE.md')",
            "SET enable_external_access=true",
        ):
            with pytest.raises(QueryRefused):
                pair.query(bad)
    with pytest.raises(Refused, match="distinct assays"):
        PairedReader(root, sr=ASSAY, hifi=ASSAY)
    with pytest.raises(Refused, match="wrong assay platform"):
        PairedReader(root, sr=LR, hifi=ASSAY)

    def mismatch(db, manifests, aliases=None):
        raise Refused("discordant samples")

    monkeypatch.setattr(pair_identity, "verify_pair", mismatch)
    with pytest.raises(Refused, match="discordant samples"):
        PairedReader(root, sr=ASSAY, hifi=LR)


@pytest.mark.parametrize("assay", [ASSAY, LR])
def test_either_damaged_catalog_withholds_even_the_other_assay(paired, assay):
    from genome_sync.activation import target

    root = paired.destination
    path = target(root, assay, _manifest(paired)["active_results"][assay]) / DB
    with PairedReader(root, sr=ASSAY, hifi=LR) as pair:
        def damage(value):
            path.chmod(0o600)
            path.write_bytes(b"changed")
            return value

        pair._db.create_function("damage", damage, ["INTEGER"], "INTEGER", side_effects=True)
        rows = []
        with pytest.raises(Refused, match="size mismatch"):
            rows.extend(pair.query("SELECT damage(val) FROM sr.main.claims"))
        assert rows == []


def test_new_hifi_generation_discards_results_during_select(paired, tmp_path):
    publish(paired, tmp_path / "next", LR, 2)
    with PairedReader(paired.destination, sr=ASSAY, hifi=LR) as pair:
        def replace(value):
            sync(paired)
            return value

        pair._db.create_function("advance", replace, ["INTEGER"], "INTEGER", side_effects=True)
        rows = []
        with pytest.raises(SnapshotStaleWithdrawn, match="multi-assay install changed"):
            rows.extend(pair.query("SELECT advance(depth) FROM sr.main.observations"))
        assert not rows


def test_sr_withdrawal_discards_a_failed_hifi_select(paired):
    with PairedReader(paired.destination, sr=ASSAY, hifi=LR) as pair:
        def revoke(value):
            _write_results_withdrawal(paired)
            sync(paired)
            return value

        pair._db.create_function("revoke_now", revoke, ["VARCHAR"], "VARCHAR", side_effects=True)
        with pytest.raises(SnapshotStaleWithdrawn) as stale:
            pair.query("SELECT error(revoke_now(gene)) FROM hifi.main.claims")
        assert stale.value.__context__ is None


@pytest.mark.parametrize("defect,reason", [
    ("duplicate_calls", "duplicate callset"),
    ("swap", "sample swap"),
    ("signed_swap", "signed identity control"),
    ("withdrawn", "signed identity control"),
    ("calls", "catalog sample mismatch"),
])
def test_hifi_pins_rejected_before_matching(installed, tmp_path, defect, reason):
    publish(installed, tmp_path / "next", LR, 2, defect=defect)
    sync(installed)
    with pytest.raises(Refused, match=reason):
        PairedReader(installed.destination, sr=ASSAY, hifi=LR)


def test_each_arm_returns_its_own_signed_caveat(paired, tmp_path):
    publish(paired, tmp_path / "next", LR, 2, caveat="Copy count not settled.")
    sync(paired)
    with PairedReader(paired.destination, sr=ASSAY, hifi=LR) as pair:
        rows = pair.query("SELECT payload_json FROM sr.main.claims WHERE claim_id='gene/GENE'")
        assert rows == [{"payload_json": "7"}]
        named, omitted = rows.freshness["caveats"]
        assert named == {"assay": LR, "claim_id": "gene/GENE", "caveat": "Copy count not settled."}
        assert omitted["claim_id"] is None and "did not select" in omitted["caveat"]


def test_only_one_arm_caveat_and_embedded_ids(paired, tmp_path):
    warning = "Copy count not settled."
    publish(paired, tmp_path / "next", LR, 2, caveat=warning)
    sync(paired)
    with PairedReader(paired.destination, sr=ASSAY, hifi=LR) as pair:
        rows = pair.query("""
            SELECT s.caveat AS sr_caveat, h.payload_json AS copies
            FROM sr.main.claims s JOIN hifi.main.claims h USING (claim_id)
            WHERE h.gene='GENE'
        """)
        assert rows == [{"sr_caveat": None, "copies": "7"}]
        omissions = rows.freshness["caveats"]
        assert any(item["claim_id"] is None for item in omissions)
        for sql, params in (
            ("SELECT 1 /* [claim gene/GENE] */", None),
            ("SELECT payload_json FROM hifi.main.claims WHERE ? LIKE '%' || claim_id || '%'", ["[gene/GENE]"]),
            ("SELECT claim_id || '=' || payload_json AS dose FROM hifi.main.claims", None),
        ):
            found = pair.query(sql, params).freshness["caveats"]
            assert any(item["caveat"] == warning for item in found)
        assert not pair.query("SELECT 1").freshness["caveats"]
