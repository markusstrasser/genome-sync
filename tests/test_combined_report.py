"""One signed report from both assays. The long reads carry it, and it holds only for the two releases that it names."""

import json
import re
import shutil
import subprocess
import tempfile
from pathlib import Path

import duckdb
import pytest
from conftest import make_fake_genome_sync
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from test_native_activation import ASSAY, remote, sync
from test_paired_reader import LR, publish
from test_sync_integration import _manifest, _plain, _write_results_snapshot, _write_results_withdrawal

from genome_sync.activation import MARKER, rebind
from genome_sync.journal import assay_id
from genome_sync.reader import NotCombined, Reader
from genome_sync.storage import Refused, SnapshotStaleWithdrawn, encode, load, sha

KEY = Ed25519PrivateKey.from_private_bytes(bytes(range(32)))
DOMAIN = b"genome-engine/v6/combined/2\x00"
TEXT = b"What both assays say together.\n"
CAVEAT = "Copy count not settled."
OUTDATED = "The combined report in this folder was made from other releases than the current ones. It is not shown."
FILES = dict(manifest_sha256="v6/manifest.json", catalog_sha256="donor.duckdb", report_sha256="donor_report.txt")


ANSWERS = """CREATE TABLE answers AS FROM (VALUES
    ('copies/CYP2D6', 7, 'gene/GENE', 'gene/GENE', []::VARCHAR[]),
    ('controls.fingerprint/sample-001', 0, 'controls.fingerprint/sample-001', NULL, ['controls/identity_unverified'])
) t(question, case_number, sr_claim, hifi_claim, because)"""


def table(path, statement=ANSWERS):
    with duckdb.connect(str(path)) as db:
        db.execute(statement)
    return path.read_bytes()


def combine(client, tmp_path, change=lambda files, document: None, *, key=KEY, carrier=LR):
    """Sign the report of the two newest releases and publish it inside one of them, with one fault if CHANGE makes it."""
    folder = remote(client, carrier)
    marker, inventory = load(folder / MARKER), load(folder / "manifest.json")
    entries = [_plain(name, (folder.parents[1] if name.startswith("sources/") else folder).joinpath(name).read_bytes())
               for name in (entry["path"] for entry in inventory["objects"])]
    files = {"answers.duckdb": table(tmp_path / "answers.duckdb"), "donor_report.txt": TEXT}
    document = dict(
        schema="genome-engine/v6-combined/2",
        sources={mode: {field: sha((remote(client, name) / path).read_bytes()) for field, path in FILES.items()}
                 for mode, name in (("SR", ASSAY), ("HIFI", LR))},
        files={name: sha(data) for name, data in files.items()},
        basis={},
    )
    change(files, document)
    raw = encode(document)
    files.setdefault("manifest.json", raw)
    files.setdefault("manifest.sig.json", encode(dict(key_id="test", signature_hex=key.sign(DOMAIN + raw).hex())))
    entries += [_plain("combined/" + name, data) for name, data in files.items() if data is not None]
    _write_results_snapshot(client, entries, assay=carrier, published_at=marker["published_at"], include_guides=False)
    written = remote(client, carrier) / MARKER
    written.write_bytes(encode(dict(load(written), plan_sha256=marker["plan_sha256"])))


@pytest.fixture(scope="module")
def seed(tmp_path_factory):
    root = tmp_path_factory.mktemp("combined")
    client = make_fake_genome_sync(root)
    publish(client, root / "sr", ASSAY)
    publish(client, root / "lr", LR, caveat=CAVEAT)
    combine(client, root)
    sync(client)
    return client


@pytest.fixture
def client(seed, fake_genome_sync):
    shutil.copytree(remote(seed).parents[1], remote(fake_genome_sync).parents[1], dirs_exist_ok=True)
    shutil.copytree(seed.destination, fake_genome_sync.destination)
    rebind(fake_genome_sync.destination)
    return fake_genome_sync


def other_table(statement):
    """A signed table with other contents."""
    def change(files, document):
        with tempfile.TemporaryDirectory() as folder:
            files["answers.duckdb"] = table(Path(folder) / "answers.duckdb", statement)
        document["files"]["answers.duckdb"] = sha(files["answers.duckdb"])
    return change


def text(client, name="results/donor_report.txt"):
    return (client.destination / name).read_text()


def test_one_report_stands_for_both_assays(client):
    report = text(client)
    assert report.count(TEXT.decode()) == 1 and OUTDATED not in report
    assert "Evidence index" not in report  # The reports of the single assays stay in their folders.
    active = _manifest(client)["active_results"]
    assert "Assays covered: longread (HIFI), shortread (SR)" in report
    for name in (ASSAY, LR):
        path = active[name]["local_path"] + "/donor_report.txt"
        assert path in report and (client.destination / path).is_file()


@pytest.mark.parametrize("change,reason", [
    (lambda files, document: files.update({"donor_report.txt": None}), "incomplete combined report"),
    (lambda files, document: files.update({"manifest.sig.json": None}), "incomplete combined report"),
    (lambda files, document: files.update({"notes.txt": b"x"}), "incomplete combined report"),
    (lambda files, document: files.update({"donor_report.txt": b"Another text.\n"}), "combined report file mismatch"),
    (lambda files, document: files.update({"answers.duckdb": b"x"}), "combined report file mismatch"),
    (lambda files, document: document.update(schema="genome-engine/v6-combined/1"), "combined report file mismatch"),
    (lambda files, document: document["sources"]["HIFI"].update(report_sha256=sha(b"x")), "combined report of another release"),
    (lambda files, document: document["sources"]["HIFI"].update(catalog_sha256=sha(b"x")), "combined report of another release"),
    (lambda files, document: files.update({"manifest.json": encode(dict(document, basis={"rule": "x"}))}),
     "invalid signature of the combined report"),
    (other_table("CREATE TABLE answers(question VARCHAR, case_number TINYINT)"), "combined report without a question"),
    (other_table("CREATE TABLE others AS SELECT 'copies/CYP2D6' question"), "combined report without a question"),
], ids=["no_report", "no_signature", "extra", "other_report", "other_table", "schema", "other_text", "other_catalog", "unsigned_change", "no_question", "no_table"])
def test_a_faulty_combined_report_stops_the_update(client, tmp_path, change, reason):
    publish(client, tmp_path / "next", LR, 2, caveat=CAVEAT)
    combine(client, tmp_path, change)
    sync(client, fail=reason)
    assert _manifest(client)["active_results"][LR]["identity"]["generation"] == 1


@pytest.mark.parametrize("carrier,key,reason", [
    (LR, Ed25519PrivateKey.generate(), "invalid signature of the combined report"),
    (ASSAY, KEY, "combined report of another release"),
], ids=["other_key", "short_reads"])
def test_only_the_long_reads_carry_it_under_their_own_key(client, tmp_path, carrier, key, reason):
    publish(client, tmp_path / "next", carrier, 2)
    combine(client, tmp_path, key=key, carrier=carrier)
    sync(client, fail=reason)


def test_newer_short_reads_put_it_out_of_view(client, tmp_path):
    publish(client, tmp_path / "next", ASSAY, 2)
    sync(client)
    report = text(client)
    assert TEXT.decode() not in report and OUTDATED in report and report.count("Evidence index") == 2

    # The next release of the long reads names the newer short reads.
    publish(client, tmp_path / "both", LR, 2, caveat=CAVEAT)
    combine(client, tmp_path)
    sync(client)
    assert TEXT.decode() in text(client) and OUTDATED not in text(client)


def test_withdrawn_short_reads_put_it_out_of_view(client):
    _write_results_withdrawal(client)
    sync(client)
    assert TEXT.decode() not in text(client) and OUTDATED in text(client)


def test_its_name_is_no_assay():
    with pytest.raises(Refused, match="reserved assay"):
        assay_id("Combined")


def ask(client, sql, *args):
    return subprocess.run([client.command, "query", str(client.destination), *args], input=sql, env=client.environment,
                          text=True, capture_output=True, check=False)


def test_the_query_of_the_guide_gives_both_signed_answers(client):
    guide = text(client, "START_HERE.md")
    assert "genome-sync query . combined" in guide and "## Compare short reads and HiFi" not in guide
    sql, = re.findall(r"^    SELECT a\.question.*?\n(?=\n)", guide, re.M | re.S)
    done = ask(client, sql, "combined")
    assert done.returncode == 0, done.stderr
    answer = json.loads(done.stdout)
    row, = answer["rows"]
    assert row == dict(question="copies/CYP2D6", case_number=7, because=[], sr_status="value", sr_reason=None, sr_answer="7",
                       sr_caveat=None, hifi_status="value", hifi_reason=None, hifi_answer="7", hifi_caveat=CAVEAT)
    active = _manifest(client)["active_results"]
    files = {ASSAY: (ASSAY, "v6"), LR: (LR, "v6"), "combined": (LR, "combined")}
    assert answer["freshness"]["answers_sha256"] == {
        name: sha((client.destination / active[assay]["local_path"] / folder / "answers.duckdb").read_bytes())
        for name, (assay, folder) in files.items()}


def test_a_caveat_that_the_query_leaves_out_comes_with_the_answer(client):
    with Reader(client.destination, "combined") as reader:
        rows = reader.query("SELECT a.hifi_claim, h.payload_json AS copies FROM answers a JOIN hifi_answers.main.claims h ON h.claim_id = a.hifi_claim")
        assert rows == [{"hifi_claim": "gene/GENE", "copies": "7"}]
        assert dict(assay=LR, claim_id="gene/GENE", caveat=CAVEAT) in rows.freshness["caveats"]


def test_newer_short_reads_leave_the_single_assays_to_ask(client, tmp_path):
    publish(client, tmp_path / "next", ASSAY, 2)
    sync(client)
    guide = text(client, "START_HERE.md")
    assert "query . combined" not in guide and "## Compare short reads and HiFi" in guide
    with pytest.raises(NotCombined):
        Reader(client.destination, "combined")
    done = ask(client, "SELECT 1", "combined")
    assert done.returncode == 1 and not done.stdout and "Ask each assay by its ID" in done.stderr
    assert ask(client, "SELECT 1 AS x", LR).returncode == 0

    publish(client, tmp_path / "both", LR, 2, caveat=CAVEAT)
    combine(client, tmp_path)
    sync(client)
    with Reader(client.destination, "combined") as reader:
        assert len(reader.query("FROM answers")) == 2


def test_withdrawn_short_reads_withhold_every_answer(client):
    _write_results_withdrawal(client)
    sync(client)
    with pytest.raises(SnapshotStaleWithdrawn):
        Reader(client.destination, "combined")
    done = ask(client, "FROM answers", "combined")
    assert done.returncode == 1 and not done.stdout


def test_an_update_during_a_query_discards_its_rows(client, tmp_path):
    publish(client, tmp_path / "next", ASSAY, 2)
    with Reader(client.destination, "combined") as reader:
        def update(value):
            sync(client)
            return value

        reader._db.create_function("update_now", update, ["INTEGER"], "INTEGER", side_effects=True)
        rows = []
        with pytest.raises(SnapshotStaleWithdrawn):
            rows.extend(reader.query("SELECT update_now(case_number) FROM answers"))
        assert not rows


@pytest.mark.parametrize("name", ["answers.duckdb", "manifest.json", "donor_report.txt"])
def test_a_damaged_file_withholds_every_answer(client, name):
    path = client.destination / _manifest(client)["active_results"][LR]["local_path"] / "combined" / name
    path.chmod(0o600)
    path.write_bytes(path.read_bytes()[:-1] + b"x")
    with pytest.raises(Refused):
        Reader(client.destination, "combined")


def test_it_has_no_catalog(client):
    with pytest.raises(Refused, match="ask a single assay"):
        Reader(client.destination, "combined", database="donor.duckdb")
    for option in (["--catalog"], ["--hifi", LR]):
        done = ask(client, "SELECT 1", "combined", *option)
        assert done.returncode == 2 and "neither --catalog nor --hifi" in done.stderr
