"""B2-only invitations, pinned operator keys and donor activation."""

import base64
import hashlib
import json
import os
import sys
from dataclasses import replace

import pexpect
import pytest
from conftest import TEST_PUBKEYS, run_cli

from genome_sync import config, invites, store, sync
from genome_sync.invites import Grant, Refused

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


def test_substitution_and_redirect_are_refused(cloud, monkeypatch):
    code, _ = cloud.issue()
    monkeypatch.setattr(invites, "request", lambda *a, **kw: (200, b"damaged"))
    with pytest.raises(Refused, match="Invalid activation response"):
        invites.redeem(code)
    monkeypatch.setattr(invites, "request", lambda *a, **kw: (302, b""))
    with pytest.raises(Refused, match="unavailable"):
        invites.redeem(code)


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


PINNED = Grant(GRANT.donor, GRANT.key_id, GRANT.application_key, pubkeys=TEST_PUBKEYS)


@pytest.fixture
def donor_env(fake_genome_sync, monkeypatch):
    """A donor computer that knows no operator keys before activation."""
    fake_genome_sync.environment.pop("GENOME_SYNC_OPERATOR_KEYS")
    monkeypatch.setenv("XDG_CONFIG_HOME", fake_genome_sync.environment["XDG_CONFIG_HOME"])
    return fake_genome_sync


def activate(client, code, *args, env=None):
    return run_cli(client, "activate", "--code-stdin", *args, stdin=code + "\n", env=env)


def test_activate_then_sync_verify_query_and_gc(cloud, donor_env):
    """The whole donor path, with nothing but the invitation code."""
    client = donor_env
    code, _ = cloud.issue(PINNED)
    done = activate(client, code, "--dest", str(client.destination))
    assert done.returncode == 0, done.stderr
    for sensitive in (code, GRANT.key_id, GRANT.application_key):
        assert sensitive not in done.stdout + done.stderr
    assert client.config_file.stat().st_mode & 0o777 == 0o600
    assert client.config_file.parent.stat().st_mode & 0o777 == 0o700
    saved = config.load()
    assert (saved.donor, saved.key_id, saved.application_key) == (GRANT.donor, GRANT.key_id, GRANT.application_key)
    assert saved.destination == str(client.destination) and GRANT.application_key not in repr(saved)
    assert not client.destination.exists()  # activation downloads nothing

    for command in (["sync"], ["pull", "--yes"], ["--only", "results"], []):
        run = run_cli(client, *command)
        assert run.returncode == 0 and "Sync complete" in run.stdout, run.stdout + run.stderr
        assert GRANT.application_key not in run.stdout + run.stderr
    for path, data in client.payloads.items():
        assert (client.destination / path).read_bytes() == data
    folder = str(client.destination)
    assert json.loads(run_cli(client, "local", "verify", folder).stdout)["generation"] == 1
    answer = run_cli(client, "query", folder, stdin="SELECT count(*) AS n FROM claims")
    assert json.loads(answer.stdout)["rows"] == [{"n": 1}]
    assert run_cli(client, "local", "gc", folder).returncode == 0


def test_renewal_keeps_enrolled_keys_folder_and_choice(cloud, donor_env):
    client = donor_env
    code, _ = cloud.issue(SECOND)
    refused = activate(client, code)
    assert refused.returncode == 1 and "no pinned operator keys" in refused.stderr
    assert not client.config_file.exists()

    first, _ = cloud.issue(PINNED)
    assert activate(client, first, "--dest", str(client.destination)).returncode == 0
    config.save(replace(config.load(), only="results"))
    assert activate(client, code).returncode == 0
    saved = config.load()
    assert (saved.key_id, saved.only, saved.destination) == (SECOND.key_id, "results", str(client.destination))
    assert store.resolve_pubkeys() == TEST_PUBKEYS
    run = run_cli(client, "sync")
    assert run.returncode == 0 and "Original reads: skipped" in run.stdout, run.stderr


def test_activation_never_changes_another_profile(cloud, donor_env):
    client = donor_env
    config.save(config.Config("someone-else", str(client.destination), "id", "key"))
    before = client.config_file.read_bytes()
    code, _ = cloud.issue(PINNED)
    refused = activate(client, code)
    assert refused.returncode == 1 and "another profile" in refused.stderr
    assert client.config_file.read_bytes() == before


@pytest.mark.parametrize("scope_change", [{"namePrefix": "tester2/"}, {"namePrefix": None}, {"capabilities": ["writeFiles"]}])
def test_activation_refuses_access_beyond_the_donor_prefix(cloud, donor_env, scope_change):
    code, _ = cloud.issue(PINNED)
    cloud.data_scope = scope(**scope_change)
    refused = activate(donor_env, code)
    assert refused.returncode == 1 and "prefix" in refused.stderr
    assert not donor_env.config_file.exists()


def test_a_failed_check_saves_nothing_and_the_code_works_again(cloud, donor_env, monkeypatch):
    code, _ = cloud.issue(PINNED)
    with monkeypatch.context() as patch:
        patch.setattr(invites, "verify_scope", lambda _: (_ for _ in ()).throw(OSError("outage")))
        failed = activate(donor_env, code)
    assert failed.returncode == 1 and "same code again" in failed.stderr
    assert not donor_env.config_file.exists()
    assert activate(donor_env, code).returncode == 0
    assert activate(donor_env, "GS1.truncated").returncode == 1


def write_v4(client, **changes) -> bytes:
    """The setup file of the Bash client. Its access was in the credential store of the system."""
    client.config_file.parent.mkdir(parents=True, exist_ok=True)
    doc = {"schema_version": "genome-sync-config/v4", "donor": "tester", "destination": str(client.destination),
           "only": "", "exclude": ""}
    client.config_file.write_text(json.dumps({**doc, **changes}, sort_keys=True, separators=(",", ":")) + "\n")
    return client.config_file.read_bytes()


@pytest.mark.parametrize("section, only", [
    ({}, ""), ({"exclude": "lab"}, "results"), ({"exclude": "results"}, "lab"), ({"only": "lab"}, "lab")])
def test_renewal_of_a_v4_setup_keeps_its_folder_and_choice(cloud, donor_env, section, only):
    """Otherwise the next sync fills another folder, and the old one never hears of a withdrawal."""
    client = donor_env
    write_v4(client, **section)
    blocked, doctor = run_cli(client, "sync"), run_cli(client, "doctor")
    assert blocked.returncode == 1 and "genome-sync activate" in blocked.stderr
    assert doctor.returncode == 1 and "no saved access" in doctor.stdout and "no saved access" in blocked.stderr
    assert "access=missing" in run_cli(client, "status").stdout
    code, _ = cloud.issue(PINNED)
    done = activate(client, code)
    assert done.returncode == 0, done.stderr
    saved = config.load()
    assert (saved.donor, saved.destination, saved.only) == ("tester", str(client.destination), only)
    assert (saved.key_id, saved.application_key) == (GRANT.key_id, GRANT.application_key)
    assert "(activated)" in run_cli(client, "doctor").stdout
    assert json.loads(client.config_file.read_bytes())["schema_version"] == config.SCHEMA


def test_activation_never_changes_the_v4_setup_of_another_donor(cloud, donor_env):
    before = write_v4(donor_env, donor="someone-else")
    code, _ = cloud.issue(PINNED)
    refused = activate(donor_env, code)
    assert refused.returncode == 1 and "another profile" in refused.stderr
    assert donor_env.config_file.read_bytes() == before


def test_activation_replaces_an_unreadable_config(cloud, donor_env):
    client = donor_env
    client.config_file.parent.mkdir(parents=True)
    code, _ = cloud.issue(PINNED)
    for text in ("{broken", '{"schema_version": "genome-sync-config/v4", "donor": "tester"}'):
        client.config_file.write_text(text)
        blocked = run_cli(client, "sync")
        assert blocked.returncode == 1 and "genome-sync activate" in blocked.stderr
        assert activate(client, code, "--dest", str(client.destination)).returncode == 0
        assert config.load().key_id == GRANT.key_id


@pytest.mark.parametrize("answer, expected", [("", ""), ("r", "results"), ("n", None)])
def test_first_run_prompts_activate_and_choose(cloud, donor_env, monkeypatch, answer, expected):
    """Plain `genome-sync` on a new computer: code, folder, size check, download."""
    client = donor_env
    code, _ = cloud.issue(PINNED)
    codes = iter([code[:60], code])
    monkeypatch.setattr(invites, "secret", lambda _: next(codes))
    monkeypatch.setattr(sync, "interactive", lambda: True)
    asked = []

    def reply(question):
        asked.append(question)
        return answer

    monkeypatch.setattr("builtins.input", reply)
    client.environment["HOME"] = str(client.destination.parent)
    run = run_cli(client)
    assert run.returncode == 0, run.stdout + run.stderr
    assert "Copy the full code" in run.stderr
    assert any("Results only" in question for question in asked)
    root = client.destination.parent / "Genome"
    saved = config.load()
    assert saved.destination == str(root)
    if expected is None:
        assert "Cancelled" in run.stdout and not (root / "donor_report.txt").exists()
        return
    assert saved.only == expected
    assert all((root / path).exists() == (expected == "") for path in client.payloads)


def test_hidden_prompt_in_a_real_terminal(tmp_path):
    """The code is not echoed, and Ctrl-C leaves no configuration."""
    env = {**os.environ, "XDG_CONFIG_HOME": str(tmp_path), "GENOME_SYNC_NO_SELF_UPDATE": "1"}
    child = pexpect.spawn(sys.executable, ["-P", "-m", "genome_sync"], env=env, encoding="utf-8", timeout=30)
    try:
        child.expect_exact("Activation code (hidden): ")
        child.sendline("GS1.not-a-real-code")
        child.expect_exact("Copy the full code")
        assert "not-a-real-code" not in child.before
        child.expect_exact("Activation code (hidden): ")
        child.sendintr()
        child.expect_exact("stopped")
        child.expect(pexpect.EOF)
    finally:
        child.close(force=True)
    assert child.exitstatus == 130 and not list(tmp_path.iterdir())
