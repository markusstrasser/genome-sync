"""B2-only invitation, Grant pubkey pinning, and PTY enrollment tests."""

import base64
import hashlib
import io
import json
import os
from pathlib import Path

import pexpect
import pytest
from conftest import TEST_PUBKEYS, publish_generation

from genome_sync import enrollment, invites
from genome_sync.invites import Grant, Refused
from genome_sync.storage import Corrupt, sha
from genome_sync.transaction import reuse_files

GRANT = Grant("tester", "test-key-id", "not-a-real-application-key")
SECOND = Grant("tester", "second-id", "second-fake-key")
ISSUER = ("invitation-key", "secret-for-invitations")
BUCKET = "private-invitations"
BASE = "/b2api/v4/b2_"


def basic(key_id, key):
    return "Basic " + base64.b64encode(f"{key_id}:{key}".encode()).decode()


def scope(**changes):
    value = {
        "buckets": [{"name": invites.BUCKET, "id": "bucket"}],
        "capabilities": ["listBuckets", "listFiles", "readFiles"],
        "namePrefix": "tester/",
    }
    value.update(changes)
    return value


def response(data):
    return 200, json.dumps(data).encode()


class Storage:
    """Independent B2 contract double. Only a temporary token can read an invitation."""

    def __init__(self):
        self.objects = {}
        self.permissions = {}
        self.revoked = set()
        self.expiry_ms = None
        self.data_scope = scope()
        self.issuer_scope = scope(
            buckets=[{"name": BUCKET, "id": "private"}],
            capabilities=["listBuckets", "writeFiles", "shareFiles"],
            namePrefix="invitations/",
        )
        self.kind = "allPrivate"
        self.api = "https://api001.backblazeb2.com"
        self.files = "https://f001.backblazeb2.com"
        self.upload = "https://pod-000-1005-03.backblaze.com/b2api/v4/b2_upload_file?cvt=abc&bucket=private"
        self.receipt = {}
        self.auth = {}
        self.token = "temporary.synthetic-token"
        self.calls = []
        self.now = 1_800_000_000

    def issue(self, grant=GRANT, hours=72):
        return invites.issue(grant, *ISSUER, hours)

    def request(self, host, method, path, *, body=None, headers=None):
        self.calls.append((host, method, path, headers, body))
        token = headers["Authorization"]
        if path == BASE + "authorize_account":
            assert host == "api.backblazeb2.com" and method == "GET"
            if token == basic(*ISSUER):
                allowed = self.issuer_scope
            else:
                [grant] = [g for g in (GRANT, SECOND) if basic(g.key_id, g.application_key) == token]
                if grant.key_id in self.revoked:
                    return 401, b""
                allowed = self.data_scope
            return response({
                "apiInfo": {"storageApi": {"allowed": allowed, "apiUrl": self.api, "downloadUrl": self.files}},
                "authorizationToken": "account-token",
                "accountId": "account",
                "applicationKeyExpirationTimestamp": self.expiry_ms,
            })
        if host == "f001.backblazeb2.com":
            assert method == "GET" and body is None and "?" not in path
            name, expires = self.permissions.get(token, ("", 0))
            if self.now >= expires or path != f"/file/{BUCKET}/{name}":
                return 401, b""
            return 200, self.objects[name]
        assert method == "POST"
        if host == "pod-000-1005-03.backblaze.com":
            assert path == BASE + "upload_file?cvt=abc&bucket=private"
            assert token == "upload-token"
            name = headers["X-Bz-File-Name"]
            digest = hashlib.sha1(body, usedforsecurity=False).hexdigest()
            assert digest == headers["X-Bz-Content-Sha1"] and name.startswith("invitations/")
            self.objects[name] = body
            return response({
                "bucketId": "private",
                "contentLength": len(body),
                "fileId": "file",
                "contentSha1": digest,
                "fileName": name,
                **self.receipt,
            })
        assert host == "api001.backblazeb2.com" and token == "account-token"
        args = json.loads(body)
        assert args["bucketId"] == "private"
        if path == BASE + "list_buckets":
            assert args["accountId"] == "account"
            return response({"buckets": [{"bucketType": self.kind, "bucketName": BUCKET, "bucketId": "private"}]})
        if path == BASE + "get_upload_url":
            return response({"bucketId": "private", "uploadUrl": self.upload, "authorizationToken": "upload-token"})
        assert path == BASE + "get_download_authorization"
        name = args["fileNamePrefix"]
        assert name in self.objects
        temporary = self.token + str(len(self.permissions))
        self.permissions[temporary] = (name, self.now + args["validDurationInSeconds"])
        return response({"bucketId": "private", "fileNamePrefix": name, "authorizationToken": temporary, **self.auth})


@pytest.fixture
def cloud(tmp_path, monkeypatch):
    fake = Storage()
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "operator"))
    monkeypatch.setattr(invites, "request", fake.request)
    monkeypatch.setattr(invites, "time", type("Clock", (), {"time": lambda: fake.now}))
    return fake


def grant_safe(blob, code):
    return all(item.encode() not in blob for item in (GRANT.donor, GRANT.key_id, GRANT.application_key, *ISSUER, code))


@pytest.mark.parametrize("hours", [24, 72, 120])
def test_window_and_replay(cloud, hours, tmp_path):
    code, expires = cloud.issue(hours=hours)
    invitation = invites.Invitation.parse(code)
    name, token_expiry = cloud.permissions[invitation.token]
    assert token_expiry == expires == cloud.now + hours * 3600
    assert name == "invitations/" + hashlib.sha256(invitation.key).hexdigest()
    assert cloud.calls[-1][3]["Authorization"] == invitation.token
    assert grant_safe(cloud.objects[name], code)
    [path] = (tmp_path / "operator/genome-sync/issued").iterdir()
    assert path.stat().st_mode & 0o777 == 0o600
    assert json.loads(path.read_bytes()) == {"key_id": GRANT.key_id, "object": name, "expires": expires}
    packed = base64.urlsafe_b64decode(code[4:-4] + "===")
    assert all(secret.encode() not in packed for secret in (*ISSUER, GRANT.application_key, GRANT.donor))
    assert invites.redeem(code) == GRANT
    cloud.now = expires - 1
    assert invites.redeem(code) == GRANT
    cloud.now = expires
    with pytest.raises(Refused, match="expired"):
        invites.redeem(code)
    cloud.permissions[invitation.token] = (name, expires + 10)
    with pytest.raises(Refused, match="expired"):
        invites.redeem(code)


def test_grant_optional_pinned_pubkeys_roundtrip_and_rejects_small_order(cloud):
    pinned = Grant("tester", "test-key-id", "not-a-real-application-key", pubkeys=TEST_PUBKEYS)
    code, _ = cloud.issue(pinned)
    redeemed = invites.redeem(code)
    assert redeemed == pinned and redeemed.pubkeys == TEST_PUBKEYS

    with pytest.raises(Refused, match="operator keys"):
        Grant("tester", "test-key-id", "not-a-real-application-key", pubkeys={"bad": "00" * 32})


def test_data_key_must_outlast_invitation(cloud):
    cloud.expiry_ms = (cloud.now + 72 * 3600) * 1000
    with pytest.raises(Refused, match="beyond"):
        cloud.issue()
    assert not cloud.objects
    cloud.expiry_ms += 86400 * 1000
    code, _ = cloud.issue()
    assert invites.redeem(code) == GRANT


def test_one_key_per_invitation_including_replay(cloud):
    code, _ = cloud.issue()
    left, right = invites.redeem(code), invites.redeem(code)
    with pytest.raises(Refused, match="already been reserved"):
        cloud.issue()
    assert len(cloud.objects) == 1
    other, _ = cloud.issue(SECOND)
    cloud.revoked.add(GRANT.key_id)
    for grant in left, right:
        with pytest.raises(Refused):
            invites.verify_scope(grant)
    invites.verify_scope(invites.redeem(other))


@pytest.mark.parametrize("defect", [
    "public", "prefix", "delivery", "broad", "api", "files", "upload", "receipt", "scope", "bucket", "account", "token",
])
def test_issuer_refuses_wrong_bucket_scope_endpoints_and_receipts(cloud, defect):
    if defect == "public":
        cloud.kind = "allPublic"
    elif defect == "prefix":
        cloud.issuer_scope["namePrefix"] = None
    elif defect == "delivery":
        cloud.issuer_scope["buckets"][0]["name"] = invites.BUCKET
    elif defect == "broad":
        cloud.issuer_scope["capabilities"].append("deleteFiles")
    elif defect in ("api", "files", "upload"):
        setattr(cloud, defect, "https://f001.backblazeb2.com.invalid/b2api/v4/b2_upload_file")
    elif defect == "receipt":
        cloud.receipt["contentSha1"] = "0" * 40
    elif defect == "scope":
        cloud.auth["fileNamePrefix"] = "invitations/"
    elif defect == "bucket":
        cloud.auth["bucketId"] = "other"
    elif defect == "account":
        cloud.auth["authorizationToken"] = "account-token"
    elif defect == "token":
        cloud.auth["authorizationToken"] = "incorrect"
    with pytest.raises(Refused):
        cloud.issue()
    if defect not in ("receipt", "scope", "bucket", "account", "token"):
        assert not cloud.objects
    else:
        with pytest.raises(Refused, match="already been reserved"):
            cloud.issue()


def test_secret_never_sent_to_arbitrary_host(cloud):
    code, _ = cloud.issue()
    invitation = invites.Invitation.parse(code)
    cloud.calls.clear()
    for fields in (b"f001.invalid.bucket.invite", b"001.private/path.token", b"001.private.token\r\nBad"):
        malformed = "GS1." + base64.urlsafe_b64encode(invitation.key + fields).decode().rstrip("=") + ".END"
        with pytest.raises(invites.InvalidCode):
            invites.redeem(malformed)
    for malformed in (code[:-1], "old-invitation", "GS1." + "A" * 900 + ".END"):
        with pytest.raises(invites.InvalidCode):
            invites.redeem(malformed)
    assert not cloud.calls
    assert invites.redeem(code) == GRANT
    [(host, method, path, headers, body)] = cloud.calls
    assert (host, method, body) == ("f001.backblazeb2.com", "GET", None)
    assert headers["Authorization"] == invitation.token and path.endswith(invites._object(invitation.key))
    assert base64.urlsafe_b64encode(invitation.key).decode().rstrip("=") not in repr(cloud.calls)


@pytest.mark.parametrize("changes", [
    {"namePrefix": "tester"}, {"namePrefix": "tester2/"}, {"namePrefix": None},
    {"capabilities": ["listFiles", "readFiles"]}, {"capabilities": [*invites.RIGHTS, "writeFiles"]},
    {"buckets": []}, {"buckets": [{"id": "x", "name": "other"}]},
    {"buckets": [{"id": "a", "name": invites.BUCKET}, {"id": "b", "name": "other"}]},
])
def test_refuse_broad_or_unusable_access_at_issuance_and_on_device(cloud, changes):
    cloud.data_scope = scope(**changes)
    with pytest.raises(Refused):
        cloud.issue()
    assert not cloud.objects
    with pytest.raises(Refused):
        invites.verify_scope(GRANT)


def test_decline_untrusted_store_before_redemption(cloud, monkeypatch):
    monkeypatch.setattr(enrollment, "secret", lambda _: pytest.fail("asked for a code"))
    with pytest.raises(Refused):
        enrollment.enroll(object(), "profile", "")


class Store:
    def __init__(self):
        self.values = {}

    def get_password(self, service, name):
        return self.values.get((service, name))

    def set_password(self, service, name, value):
        self.values[service, name] = value

    def delete_password(self, service, name):
        del self.values[service, name]


def test_resume_if_b2_check_fails_and_do_not_replace_other_profile(cloud, monkeypatch):
    code, _ = cloud.issue()
    store = Store()
    monkeypatch.setattr(enrollment, "secure", lambda _: True)
    with pytest.raises(Refused, match="No pending setup"):
        enrollment.enroll(store, "profile", "", resume_only=True)
    monkeypatch.setattr(enrollment, "secret", lambda _: code)
    monkeypatch.setattr(enrollment, "verify_scope", lambda _: (_ for _ in ()).throw(OSError("outage")))
    with pytest.raises(OSError):
        enrollment.enroll(store, "profile", "")
    monkeypatch.setattr(enrollment, "secret", lambda _: pytest.fail("second code"))
    cloud.now += 120 * 3600
    monkeypatch.setattr(enrollment, "verify_scope", invites.verify_scope)
    with pytest.raises(Refused, match="another profile"):
        enrollment.enroll(store, "profile", "other")
    monkeypatch.setattr("builtins.input", lambda: "")
    assert enrollment.enroll(store, "profile", "", replace=True) == GRANT


def test_substitution_and_redirect_are_refused(cloud, monkeypatch):
    code, _ = cloud.issue()
    monkeypatch.setattr(invites, "request", lambda *a, **kw: (200, b"damaged"))
    with pytest.raises(Refused, match="Invalid activation response"):
        invites.redeem(code)
    monkeypatch.setattr(invites, "request", lambda *a, **kw: (302, b""))
    with pytest.raises(Refused, match="unavailable"):
        invites.redeem(code)


@pytest.mark.parametrize("choice", ["", "r"])
def test_private_terminal_first_download_and_repeat(cloud, fake_genome_sync, tmp_path, choice):
    """End-to-end PTY enrollment (zero GENOME_SYNC_OPERATOR_KEYS env!), first download, and Gen-2 repeat sync."""
    client = fake_genome_sync
    remote_root = Path(client.environment["FAKE_B2_ROOT"])
    cloud.token = "T" * 612
    pinned_grant = Grant(GRANT.donor, GRANT.key_id, GRANT.application_key, pubkeys=TEST_PUBKEYS)
    code, _ = cloud.issue(pinned_grant)
    assert 880 <= len(code) <= invites.MAX_CODE
    blob = tmp_path / "offline-invitation"
    blob.write_text(json.dumps({"objects": {k: v.decode() for k, v in cloud.objects.items()},
                                "permissions": cloud.permissions}))
    tools = Path(client.environment["PATH"].split(os.pathsep)[0])
    shim = tools / "python-for-fixture"
    shim.write_text("""#!/bin/bash
if [ "$3" = genome_sync.enrollment ]; then
    exec "$REAL_PYTHON" -I "$FIXTURE" "$@"
fi
exec "$REAL_PYTHON" "$@"
""")
    shim.chmod(0o700)
    bash = tools / "bash"
    bash.write_text('#!/bin/bash\nexport REAL_PYTHON="$GENOME_SYNC_PYTHON"\nexport GENOME_SYNC_PYTHON="$SHIM"\nexec /bin/bash "$@"\n')
    bash.chmod(0o700)
    fixtures = tmp_path / "offline.py"
    fixtures.write_text(r'''
import sys, os, json
from pathlib import Path
sys.path.insert(0, os.environ["TESTS"])
from test_invites import enrollment, invites, Storage, Store
class FakeStore(Store):
    def __init__(self):
        super().__init__()
        self.file = Path(os.environ["MOCK_KEYCHAIN"])
        if self.file.exists():
            self.values = {(enrollment.PENDING, k): v for k, v in json.loads(self.file.read_text()).items()}
    def save(self):
        self.file.write_text(json.dumps({k: v for (_, k), v in self.values.items()}))
store = FakeStore()
cloud = Storage()
data = json.loads(Path(os.environ["OFFLINE_STORAGE"]).read_text())
cloud.objects = {k: v.encode() for k, v in data["objects"].items()}
cloud.permissions = data["permissions"]
invites.request = cloud.request
invites.time = type("Clock", (), {"time": lambda: cloud.now})
enrollment.keyring.get_keyring = lambda: store
enrollment.secure = lambda _: True
sys.argv = sys.argv[3:]
try:
    enrollment.main()
finally:
    store.save()
''')
    env = dict(
        client.environment,
        FIXTURE=str(fixtures),
        TESTS=str(Path(__file__).parent.absolute()),
        MOCK_KEYCHAIN=str(tmp_path / "mock-secure"),
        SHIM=str(shim),
        OFFLINE_STORAGE=str(blob),
    )
    # BLOCK 1: exercise real enrolled operator-keys.json without any env-var crutch!
    env.pop("GENOME_SYNC_OPERATOR_KEYS", None)
    transcript = io.StringIO()

    def start():
        p = pexpect.spawn(str(client.command), [], env=env, encoding="utf-8", timeout=45)
        p.logfile_read = transcript
        return p

    first = start()
    first.expect_exact("Activation code (hidden): ")
    if choice:
        first.send(code[:60] + "\n" + code[60:] + "\n")
        first.expect_exact("Copy the full code")
        first.expect_exact("Activation code (hidden): ")
    first.sendline(code)
    first.expect_exact("Save your genome data where?")
    first.sendline(str(client.destination))
    assert first.expect_exact(["Download everything", "Apply this verified update?"], timeout=15) == 0
    first.sendline("n")
    first.expect(pexpect.EOF)
    first.close()
    assert first.exitstatus == 0 and not client.config_file.exists()

    blob.write_text(json.dumps({"objects": {}, "permissions": {}}))
    resumed = start()
    resumed.expect_exact("Resuming setup with saved access")
    resumed.expect_exact("Save your genome data where?")
    resumed.sendline(str(client.destination))
    assert resumed.expect_exact(["Download everything", "Apply this verified update?"], timeout=15) == 0
    resumed.sendline(choice)
    if choice:
        resumed.expect_exact("Apply this verified update?")
        resumed.sendline("")
    resumed.expect(pexpect.EOF)
    resumed.close()
    assert resumed.exitstatus == 0, transcript.getvalue()
    assert "Report:" in transcript.getvalue()
    assert code[:60] not in transcript.getvalue() and code[60:] not in transcript.getvalue()
    assert json.loads(client.config_file.read_bytes())["only"] == ("results" if choice else "")
    enrolled_keys_file = Path(env["XDG_CONFIG_HOME"]) / "genome-sync" / "operator-keys.json"
    assert enrolled_keys_file.is_file() and (enrolled_keys_file.stat().st_mode & 0o777) == 0o600
    assert json.loads(enrolled_keys_file.read_bytes()) == TEST_PUBKEYS
    for path in client.payloads:
        assert (client.destination / path).exists() == (not choice)
    assert json.loads((tmp_path / "mock-secure").read_text()) == {}
    log = Path(env["XDG_STATE_HOME"]) / "genome-sync" / "sync.log"
    for sensitive in (code, GRANT.application_key, GRANT.key_id):
        assert sensitive not in transcript.getvalue() + log.read_text() + client.config_file.read_text()

    env["FAKE_B2_DOWNLOAD_LOG"] = str(tmp_path / "again")
    if not choice:
        publish_generation(
            remote_root,
            donor=client.donor,
            generation=2,
            control_seq=2,
            labs={
                "labs/sr_1/reads.cram": (
                    "sr_1",
                    client.payloads["labs/sr_1/reads.cram"],
                    client.payloads["labs/sr_1/reads.cram.crai"],
                )
            },
        )
    repeated = start()
    if choice:
        repeated.expect_exact("What should be synced?")
        repeated.sendline("")
    repeated.expect_exact("Apply this verified update?")
    repeated.sendline("")
    repeated.expect_exact("Sync complete.")
    repeated.expect(pexpect.EOF)
    repeated.close()
    assert repeated.exitstatus == 0
    requested = (tmp_path / "again").read_text()
    assert not any(path in requested for path in client.payloads)
    if not choice:
        assert "since your last visit" in transcript.getvalue()


def test_operator_prints_verified_code_only_and_reports_expiry(cloud, monkeypatch, capsys, tmp_path):
    monkeypatch.setattr(invites.sys.stdout, "isatty", lambda: True)
    monkeypatch.delenv("GENOME_SYNC_OPERATOR_KEYS", raising=False)
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "empty-cfg"))

    # BLOCK 1: refusing to issue an unverifiable invitation when no operator keys exist (before prompting!)
    monkeypatch.setattr(invites, "secret", lambda _: pytest.fail("prompted without pinned pubkeys"))
    with pytest.raises(SystemExit) as missing_err:
        invites.operator([])
    assert missing_err.value.code == 1
    assert "--pubkeys" in capsys.readouterr().err

    inputs = iter([GRANT.donor, GRANT.key_id, GRANT.application_key, *ISSUER] * 2)
    monkeypatch.setattr(invites, "secret", lambda _: next(inputs))
    invites.operator(["--pubkeys", json.dumps(TEST_PUBKEYS)])
    text = capsys.readouterr().out
    code = text.splitlines()[-1]
    assert "activate until" in text and all(k not in text for k in (*ISSUER, GRANT.application_key))
    assert invites.redeem(code) == Grant(GRANT.donor, GRANT.key_id, GRANT.application_key, pubkeys=TEST_PUBKEYS)
    assert next(iter(cloud.permissions.values()))[1] == cloud.now + 72 * 3600
    with pytest.raises(SystemExit) as error:
        invites.operator(["--pubkeys", json.dumps(TEST_PUBKEYS)])
    assert error.value.code == 1 and not capsys.readouterr().out


def test_failed_readback_never_prints_code(cloud, monkeypatch, capsys, tmp_path):
    monkeypatch.setattr(invites.sys.stdout, "isatty", lambda: True)
    monkeypatch.delenv("GENOME_SYNC_OPERATOR_KEYS", raising=False)
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "empty-cfg"))
    inputs = iter([GRANT.donor, GRANT.key_id, GRANT.application_key, *ISSUER])
    monkeypatch.setattr(invites, "secret", lambda _: next(inputs))
    monkeypatch.setattr(invites.Invitation, "download", lambda self: b"wrong")
    with pytest.raises(SystemExit):
        invites.operator(["--hours", "120", "--pubkeys", json.dumps(TEST_PUBKEYS)])
    assert next(iter(cloud.permissions.values()))[1] == cloud.now + 120 * 3600
    output = capsys.readouterr()
    assert not output.out and "readback" in output.err


def test_b2_renewal_without_pubkeys_preserves_existing_operator_keys(cloud, fake_genome_sync, tmp_path):
    """BLOCK 2: `genome-sync activate` with an invitation omitting pubkeys MUST NOT delete operator-keys.json."""
    import subprocess

    client = fake_genome_sync
    # Issue a renewal grant with pubkeys=None (legacy/keyless renewal invitation)
    code, _ = cloud.issue(GRANT)
    blob = tmp_path / "renew-invitation"
    blob.write_text(json.dumps({"objects": {k: v.decode() for k, v in cloud.objects.items()},
                                "permissions": cloud.permissions}))
    tools = Path(client.environment["PATH"].split(os.pathsep)[0])
    shim = tools / "python-for-renew"
    shim.write_text("""#!/bin/bash
if [ "$3" = genome_sync.enrollment ]; then
    exec "$REAL_PYTHON" -I "$FIXTURE" "$@"
fi
exec "$REAL_PYTHON" "$@"
""")
    shim.chmod(0o700)
    bash = tools / "bash"
    bash.write_text('#!/bin/bash\nexport REAL_PYTHON="$GENOME_SYNC_PYTHON"\nexport GENOME_SYNC_PYTHON="$SHIM"\nexec /bin/bash "$@"\n')
    bash.chmod(0o700)
    fixtures = tmp_path / "offline_renew.py"
    fixtures.write_text(r'''
import sys, os, json
from pathlib import Path
sys.path.insert(0, os.environ["TESTS"])
from test_invites import enrollment, invites, Storage, Store
class FakeStore(Store):
    def __init__(self):
        super().__init__()
        self.file = Path(os.environ["MOCK_KEYCHAIN"])
        if self.file.exists():
            self.values = {(enrollment.PENDING, k): v for k, v in json.loads(self.file.read_text()).items()}
    def save(self):
        self.file.write_text(json.dumps({k: v for (_, k), v in self.values.items()}))
store = FakeStore()
cloud = Storage()
data = json.loads(Path(os.environ["OFFLINE_STORAGE"]).read_text())
cloud.objects = {k: v.encode() for k, v in data["objects"].items()}
cloud.permissions = data["permissions"]
invites.request = cloud.request
invites.time = type("Clock", (), {"time": lambda: cloud.now})
enrollment.keyring.get_keyring = lambda: store
enrollment.secure = lambda _: True
sys.argv = sys.argv[3:]
try:
    enrollment.main()
finally:
    store.save()
''')
    env = dict(
        client.environment,
        FIXTURE=str(fixtures),
        TESTS=str(Path(__file__).parent.absolute()),
        MOCK_KEYCHAIN=str(tmp_path / "mock-secure"),
        SHIM=str(shim),
        OFFLINE_STORAGE=str(blob),
    )
    env.pop("GENOME_SYNC_OPERATOR_KEYS", None)
    # Seed existing enrolled operator-keys.json (0o600 inside private 0o700 config dir)
    cfg_dir = Path(env["XDG_CONFIG_HOME"]) / "genome-sync"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(cfg_dir, 0o700)
    key_file = cfg_dir / "operator-keys.json"
    key_file.write_text(json.dumps(TEST_PUBKEYS, sort_keys=True), encoding="utf-8")
    os.chmod(key_file, 0o600)

    # Run `genome-sync activate` (ENROLL=replace) with the keyless renewal code
    p = pexpect.spawn(str(client.command), ["activate"], env=env, encoding="utf-8", timeout=45)
    p.expect_exact("Activation code (hidden): ")
    p.sendline(code)
    p.expect_exact("Save your genome data where?")
    p.sendline(str(client.destination))
    p.expect_exact("Download everything")
    p.sendline("")
    p.expect(pexpect.EOF)
    p.close()
    assert p.exitstatus == 0

    # Existing operator-keys.json MUST still exist, and offline verify + query MUST work without env keys!
    assert key_file.is_file() and json.loads(key_file.read_bytes()) == TEST_PUBKEYS
    ver = subprocess.run(
        [str(client.command), "local", "verify", str(client.destination)],
        env=env,
        text=True,
        capture_output=True,
        check=False,
    )
    assert ver.returncode == 0, ver.stdout + ver.stderr
    q = subprocess.run(
        [str(client.command), "query", str(client.destination)],
        input="SELECT claim_id FROM clinical_findings",
        env=env,
        text=True,
        capture_output=True,
        check=False,
    )
    assert q.returncode == 0, q.stdout + q.stderr


def test_replacement_cannot_lose_pending_grant(cloud, monkeypatch):
    store = Store()
    monkeypatch.setattr(enrollment, "secure", lambda _: True)
    code, _ = cloud.issue()
    monkeypatch.setattr(enrollment, "secret", lambda _: code)
    assert enrollment.enroll(store, "profile", "") == GRANT
    saved = store.values.copy()
    code, _ = cloud.issue(SECOND)
    monkeypatch.setattr("builtins.input", lambda: "n")
    cloud.data_scope["namePrefix"] = None
    with pytest.raises(Refused):
        enrollment.enroll(store, "profile", "tester", replace=True)
    assert store.values == saved
    cloud.data_scope = scope()
    original = store.set_password

    def interrupt(service, account, value):
        original(service, account, value)
        if SECOND.application_key in value:
            raise OSError("interrupted")

    monkeypatch.setattr(store, "set_password", interrupt)
    with pytest.raises(OSError):
        enrollment.enroll(store, "profile", "tester", replace=True)
    assert store.values == saved


def test_an_unrelated_folder_does_not_allow_reuse(tmp_path):
    folder = tmp_path / "old"
    state = folder / ".genome-sync"
    state.mkdir(parents=True)
    (state / "state.json").touch()
    with pytest.raises(Refused, match="fresh empty"):
        enrollment.bind_folder(tmp_path, folder, GRANT.key_id)


def test_lost_local_copy_cannot_turn_into_an_unapproved_transfer(tmp_path):
    root = tmp_path / "folder"
    (root / "generations").mkdir(parents=True)
    digest = sha(b"old")
    queue = tmp_path / "todo.tsv"
    row = f"reused-local\tunverified\t3\t{digest}\tremote\tgenerations/.staging-g1/new\tidentity\t3\t{digest}\tsource\n"
    queue.write_text(row)
    (root / "source").write_bytes(b"bad")
    with pytest.raises(Corrupt, match="new estimate"):
        reuse_files(root, tmp_path)
    assert queue.read_text() == row and not (root / "generations/.staging-g1/new").exists()
    (root / "source").write_bytes(b"old")
    reuse_files(root, tmp_path)
    assert not queue.read_bytes() and (root / "generations/.staging-g1/new").read_bytes() == b"old"


def test_b1_invite_pubkeys_flow_and_offline_resolution(cloud, monkeypatch, capsys, tmp_path):
    """B1: operator --pubkeys -> Grant -> enrollment 4th line -> private operator-keys.json."""
    from conftest import TEST_PUBKEYS

    from genome_sync import wire

    monkeypatch.setattr(invites.sys.stdout, "isatty", lambda: True)
    key_file = tmp_path / "op-keys.json"
    key_file.write_text(json.dumps(TEST_PUBKEYS), encoding="utf-8")
    inputs = iter([GRANT.donor, GRANT.key_id, GRANT.application_key, *ISSUER])
    monkeypatch.setattr(invites, "secret", lambda _: next(inputs))
    invites.operator(["--pubkeys", f"@{key_file}"])
    code = capsys.readouterr().out.splitlines()[-1]
    redeemed = invites.redeem(code)
    assert redeemed.pubkeys == TEST_PUBKEYS

    # enrollment.main() emits 4th line JSON pubkeys
    store = Store()
    monkeypatch.setattr(enrollment, "secure", lambda _: True)
    monkeypatch.setattr(enrollment.keyring, "get_keyring", lambda: store)
    monkeypatch.setattr(enrollment, "secret", lambda _: code)
    cfg = tmp_path / "cfg"
    monkeypatch.setattr(enrollment.sys.stdin, "isatty", lambda: True)
    monkeypatch.setattr(enrollment.sys.stderr, "isatty", lambda: True)
    monkeypatch.setattr(enrollment.sys.stdout, "isatty", lambda: False)
    monkeypatch.setattr(enrollment.sys, "argv", ["enrollment", "auto", str(cfg), ""])
    enrollment.main()
    lines = capsys.readouterr().out.splitlines()
    assert len(lines) == 4
    assert json.loads(lines[3]) == TEST_PUBKEYS
    assert wire.validate_pubkeys(json.loads(lines[3])) == {k: bytes.fromhex(v) for k, v in TEST_PUBKEYS.items()}
