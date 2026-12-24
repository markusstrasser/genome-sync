"""One signed report from both assays. The long reads carry it, and it holds only for the two releases that it names."""

import shutil

import duckdb
import pytest
from conftest import make_fake_genome_sync
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from test_native_activation import ASSAY, remote, sync
from test_paired_reader import LR, publish
from test_sync_integration import _manifest, _plain, _write_results_snapshot, _write_results_withdrawal

from genome_sync.activation import MARKER, rebind
from genome_sync.journal import assay_id
from genome_sync.storage import Refused, encode, load, sha

KEY = Ed25519PrivateKey.from_private_bytes(bytes(range(32)))
DOMAIN = b"genome-engine/v6/combined/2\x00"
TEXT = b"What both assays say together.\n"
CAVEAT = "Copy count not settled."
OUTDATED = "The combined report in this folder was made from other releases than the current ones. It is not shown."
FILES = dict(manifest_sha256="v6/manifest.json", catalog_sha256="donor.duckdb", report_sha256="donor_report.txt")


def table(path):
    with duckdb.connect(str(path)) as db:
        db.execute("""CREATE TABLE answers AS FROM (VALUES
            ('copies/CYP2D6', 7, 'gene/GENE', 'gene/GENE', []::VARCHAR[]),
            ('controls.fingerprint/sample-001', 0, 'controls.fingerprint/sample-001', NULL, ['controls/identity_unverified'])
        ) t(question, case_number, sr_claim, hifi_claim, because)""")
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
], ids=["no_report", "no_signature", "extra", "other_report", "other_table", "schema", "other_text", "other_catalog", "unsigned_change"])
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
