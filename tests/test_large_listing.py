"""Drive the real recipient verifier from a 4.7.1 listing, with no network or large copy."""

import hashlib
import json
from importlib.metadata import version
from pathlib import Path

import pytest
from b2._internal.json_encoder import B2CliJsonEncoder
from b2sdk.v3 import FileVersionFactory
from conftest import SETUP_KEYS, _write_lab_snapshot
from test_sync_integration import _manifest, _run

# 5 GiB plus one zero byte. Independent SHA-1 / SHA-256 over 640 blocks of
# 8 MiB of zeros plus one byte. The fake transport creates a sparse file.
SIZE = 5 * 1024**3 + 1
SHA1 = "aaf6c688e7fa847b5afc71f59c3830aca6b467ea"
SHA256 = "edcddf01fc829bf06be2b5393a9793cdd43598a0fd483c57f41a9b58183f6e33"


@pytest.mark.parametrize(("checksum", "damage", "failure"), [
    (SHA1, False, None),
    (None, False, None),
    ("f" * 40, False, "download SHA-1 mismatch"),
    (None, True, "download SHA-256 violates activated plan"),
])
def test_large_lab_object_through_recipient(fake_genome_sync, checksum, damage, failure):
    client = fake_genome_sync
    remote = Path(client.environment["FAKE_B2_ROOT"])
    name = "labs/shortread/reads.cram"
    _write_lab_snapshot(remote, client.donor, {name: b""})
    payload = remote / client.donor / name
    payload.unlink()  # Only the control files exist in fake storage.
    plan, marker = payload.parent / "lab_manifest.json", payload.parent / "_COMPLETE.json"
    manifest = json.loads(plan.read_bytes())
    manifest["objects"][0].update(bytes=SIZE, sha256=SHA256)
    manifest["selected_bytes"] = SIZE
    plan.write_text(json.dumps(manifest))
    completion = json.loads(marker.read_bytes())
    completion.update(selected_bytes=SIZE, plan_sha256=hashlib.sha256(plan.read_bytes()).hexdigest())
    marker.write_text(json.dumps(completion))

    assert version("b2") == "4.7.1"
    metadata = {"large_file_sha1": checksum} if checksum else {}
    obj = FileVersionFactory(None).from_api_response({
        "contentLength": SIZE, "fileName": f"{client.donor}/{name}", "fileId": "synthetic",
        "accountId": "account", "bucketId": "bucket", "action": "upload", "uploadTimestamp": 1,
        "fileRetention": {"isClientAuthorizedToRead": False}, "legalHold": {"isClientAuthorizedToRead": False},
        "contentSha1": "none", "fileInfo": metadata, "contentType": "application/octet-stream",
    })
    listing = json.dumps([obj], cls=B2CliJsonEncoder)
    [row] = json.loads(listing)
    assert (row["size"], row["contentSha1"], row["fileInfo"]) == (SIZE, "none", metadata)
    env = dict(client.environment, **SETUP_KEYS, FAKE_B2_EXTRA_ROWS=listing,
               FAKE_B2_SPARSE_PATH=row["fileName"], FAKE_B2_SPARSE_DAMAGE=str(int(damage)))
    run = _run(client, "--only", "lab", "--dest", str(client.destination), "--yes", client.donor, environment=env)
    if failure:
        assert run.returncode and failure in run.stdout, run.stdout + run.stderr
        assert not (client.destination / name).exists()
        assert not (client.destination / ".genome-manifest.json").exists()
    else:
        assert run.returncode == 0, run.stdout + run.stderr
        item = _manifest(client)["files"][name]
        assert (item["remote_sha1"], item["sha256"], item["size"]) == (checksum, SHA256, SIZE)
        assert (client.destination / name).stat().st_size == SIZE
