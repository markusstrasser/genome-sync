"""Offline invitation lifecycle, including the host's actual WSGI application."""

import io
import json
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pexpect
import pytest
import test_native_activation as native
from test_reader_evidence import report

from genome_sync import enrollment, invites
from genome_sync.invites import Grant, Refused

delivery_bytes = native.delivery_bytes
GRANT = Grant("tester", "test-key-id", "not-a-real-application-key")


def scope(**changes):
    value = {"buckets": [{"name": invites.BUCKET, "id": "bucket"}],
                 "capabilities": ["listBuckets", "listFiles", "readFiles"], "namePrefix": "tester/"}
    value.update(changes)
    return json.dumps({"apiInfo": {"storageApi": {"allowed": value}}}).encode()


def exchange(host, method, path, *, body=None, headers=None):
    if path == "/b2api/v4/b2_authorize_account":
        assert method == "GET" and host == "api.backblazeb2.com"
        return 200, scope()
    assert method == "POST" and host == "activate.invalid"
    assert len(body) == 64 and GRANT.application_key.encode() not in body
    status = []
    data = invites.application({
        "REQUEST_METHOD": method, "PATH_INFO": path, "wsgi.input": io.BytesIO(body),
        "CONTENT_LENGTH": str(len(body)), "CONTENT_TYPE": headers["Content-Type"],
    }, lambda line, meta: status.append((int(line.split()[0]), dict(meta))))
    [(result, meta)] = status
    assert meta["Cache-Control"] == "no-store"
    return result, b"".join(data)


@pytest.fixture
def host(tmp_path, monkeypatch):
    db = tmp_path / "store"
    monkeypatch.setenv("GENOME_SYNC_INVITE_DIR", str(db))
    monkeypatch.setenv("GENOME_SYNC_ACTIVATION_HOST", "activate.invalid")
    monkeypatch.setattr(invites, "request", exchange)
    return db


def test_redeem_once_under_contention_and_after_reopen(host):
    code, expires = invites.issue(host, GRANT)
    database = host / "invites.sqlite3"
    for value in (GRANT.donor, GRANT.application_key, code):
        assert value.encode() not in database.read_bytes()

    def attempt(_):
        try:
            return invites.redeem("activate.invalid", code)
        except Refused:
            return None

    with ThreadPoolExecutor(max_workers=5) as pool:
        attempts = list(pool.map(attempt, range(5)))
    assert attempts.count(GRANT) == 1 and attempts.count(None) == 4
    with sqlite3.connect(database) as db:
        [(sealed, key, expiry, spent)] = db.execute("SELECT sealed, key_id, expires, consumed FROM invitations")
    assert sealed is None and key == GRANT.key_id and expiry == expires and spent
    assert attempt(0) is None
    with pytest.raises(sqlite3.IntegrityError):
        invites.issue(host, GRANT)


def test_expiry_does_not_extend_after_restart(host, monkeypatch):
    code, expires = invites.issue(host, GRANT)
    monkeypatch.setattr(invites.time, "time", lambda: expires)
    with pytest.raises(Refused, match="expired"):
        invites.redeem("activate.invalid", code)
    with invites.database(host) as (db, _):
        assert db.execute("SELECT sealed, consumed FROM invitations").fetchone() == (None, None)


@pytest.mark.parametrize("changes", [
    {"namePrefix": "tester"}, {"namePrefix": "tester2/"}, {"namePrefix": None},
    {"capabilities": ["listFiles", "readFiles"]}, {"capabilities": [*invites.RIGHTS, "writeFiles"]},
    {"buckets": []}, {"buckets": [{"id": "x", "name": "other"}]},
    {"buckets": [{"id": "a", "name": invites.BUCKET}, {"id": "b", "name": "other"}]},
])
def test_refuse_broad_or_unusable_access_at_issuance_and_on_device(host, monkeypatch, changes):
    monkeypatch.setattr(invites, "request", lambda *a, **kw: (200, scope(**changes)))
    with pytest.raises(Refused):
        invites.issue(host, GRANT)
    assert not host.exists()
    with pytest.raises(Refused):
        invites.verify_scope(GRANT)


def test_decline_untrusted_store_before_redemption(host, monkeypatch):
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


def test_resume_if_b2_check_fails_and_do_not_replace_other_profile(host, monkeypatch):
    code, _ = invites.issue(host, GRANT)
    store = Store()
    monkeypatch.setattr(enrollment, "secure", lambda _: True)
    with pytest.raises(Refused, match="No pending setup"):
        enrollment.enroll(store, "profile", "", resume_only=True)
    monkeypatch.setattr(enrollment, "secret", lambda _: code)
    monkeypatch.setattr(enrollment, "verify_scope", lambda _: (_ for _ in ()).throw(OSError("outage")))
    with pytest.raises(OSError):
        enrollment.enroll(store, "profile", "")
    monkeypatch.setattr(enrollment, "secret", lambda _: pytest.fail("second code"))
    monkeypatch.setattr(enrollment, "verify_scope", invites.verify_scope)
    with pytest.raises(Refused, match="another profile"):
        enrollment.enroll(store, "profile", "other")
    monkeypatch.setattr("builtins.input", lambda: "")
    assert enrollment.enroll(store, "profile", "", replace=True) == GRANT


def test_substitution_and_redirect_are_refused(host, monkeypatch):
    code, _ = invites.issue(host, GRANT)
    monkeypatch.setattr(invites, "request", lambda *a, **kw: (200, b"damaged"))
    with pytest.raises(Refused, match="Invalid activation response"):
        invites.redeem("activate.invalid", code)
    monkeypatch.setattr(invites, "request", lambda *a, **kw: (302, b""))
    with pytest.raises(Refused, match="unavailable"):
        invites.redeem("activate.invalid", code)


@pytest.mark.parametrize("choice", ["", "r"])
def test_private_terminal_first_download_and_repeat(host, fake_genome_sync, delivery_bytes, tmp_path, choice):
    """A shim gives the real enrollment module synthetic network and keyring boundaries."""
    client = fake_genome_sync
    native.package(client, delivery_bytes, 1, extra=report(tmp_path))
    code, _ = invites.issue(host, GRANT)
    tools = Path(client.environment["PATH"].split(os.pathsep)[0])
    # Inject doubles only in this temporary test interpreter, never via production flags.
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
import sys
from pathlib import Path
import os
sys.path.insert(0, os.environ["TESTS"])
from test_invites import enrollment, invites, exchange, Store
import json
class FakeStore(Store):
    def __init__(self):
        super().__init__()
        self.file = Path(os.environ["MOCK_KEYCHAIN"])
        if self.file.exists():
            self.values = {(enrollment.PENDING, k): v for k, v in json.loads(self.file.read_text()).items()}
    def save(self):
        self.file.write_text(json.dumps({k: v for (_, k), v in self.values.items()}))
store = FakeStore()
invites.request = exchange
enrollment.keyring.get_keyring = lambda: store
enrollment.secure = lambda _: True
sys.argv = sys.argv[3:]
try:
    enrollment.main()
finally:
    store.save()
''')
    env = dict(client.environment, FIXTURE=str(fixtures), TESTS=str(Path(__file__).parent.absolute()),
               MOCK_KEYCHAIN=str(tmp_path / "mock-secure"), SHIM=str(shim),
               GENOME_SYNC_INVITE_DIR=str(host), GENOME_SYNC_ACTIVATION_HOST="activate.invalid")
    transcript = io.StringIO()

    def start():
        p = pexpect.spawn(str(client.command), [], env=env, encoding="utf-8", timeout=45)
        p.logfile_read = transcript
        return p

    first = start()
    first.expect_exact("Activation code (hidden): ")
    first.sendline(code)
    first.expect_exact("Save your genome data where?")
    first.sendline(str(client.destination))
    assert first.expect_exact(["Download everything", "Apply this verified update?"], timeout=15) == 0
    first.sendline("n")
    first.expect(pexpect.EOF)
    first.close()
    assert first.exitstatus == 0 and not client.config_file.exists()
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
    assert json.loads(client.config_file.read_bytes())["only"] == ("results" if choice else "")
    for path in client.payloads:
        assert (client.destination / path).exists() == (not choice)
    assert json.loads((tmp_path / "mock-secure").read_text()) == {}
    log = Path(env["XDG_STATE_HOME"]) / "genome-sync" / "sync.log"
    for sensitive in (code, GRANT.application_key, GRANT.key_id):
        assert sensitive not in transcript.getvalue() + log.read_text() + client.config_file.read_text()
    env["FAKE_B2_DOWNLOAD_LOG"] = str(tmp_path / "again")
    if not choice:
        # A subsequent results publication must leave the two raw files alone.
        folder = tmp_path / "second"
        folder.mkdir()
        native.package(client, delivery_bytes, 2, extra=report(folder))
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
    assert ("stage_a/result.tsv" in requested) == (not choice)
    if not choice:
        assert "since your last visit" in transcript.getvalue()
        assert "no complete comparison" in transcript.getvalue()


def test_interactive_summary_survives_background_queries(fake_genome_sync, delivery_bytes, tmp_path, capsys):
    from genome_sync.journal import QUERIES, Journal
    from genome_sync.summary import present

    client = fake_genome_sync
    store = Journal(client.destination, client.donor)

    def publish(number):
        folder = tmp_path / str(number)
        folder.mkdir()
        digest = native.sha(delivery_bytes[0]["v6/" + native.DB])
        changes = (f"- Earlier answers.duckdb SHA-256 `{digest}`\n"
                   f"- New answers.duckdb SHA-256 `{digest}`\n")
        extra = report(folder)
        if number > 1:
            extra += [native._plain("CHANGES.md", changes.encode()), native._plain("changes.tsv", b"")]
        native.package(client, delivery_bytes, number, extra=extra)
        native.sync(client)

    publish(1)
    present(store)
    assert "Report:" in capsys.readouterr().out
    publish(2)
    with native.Reader(client.destination, native.ASSAY) as reader:
        reader.query("SELECT 1")
    cursor = (store.base / QUERIES).read_bytes()
    present(store)
    assert "/CHANGES.md" in capsys.readouterr().out
    assert (store.base / QUERIES).read_bytes() == cursor
    present(store)
    assert "/CHANGES.md" not in capsys.readouterr().out
    publish(4)
    present(store)
    output = capsys.readouterr().out
    assert "no complete comparison" in output and "/CHANGES.md" not in output


def test_operator_only_prints_code_on_success_and_can_reconcile(host, monkeypatch, capsys):
    monkeypatch.setattr(invites.sys.stdout, "isatty", lambda: True)
    inputs = iter([GRANT.donor, GRANT.key_id, GRANT.application_key] * 2)
    monkeypatch.setattr(invites, "secret", lambda _: next(inputs))
    invites.operator([])
    text = capsys.readouterr().out
    code = text.splitlines()[-1]
    assert "expires" in text and GRANT.application_key not in text
    with pytest.raises(SystemExit) as error:
        invites.operator([])
    assert error.value.code == 1 and not capsys.readouterr().out
    for status in ("pending", "redeemed"):
        if status == "redeemed":
            assert invites.redeem("activate.invalid", code) == GRANT
        invites.operator(["--list"])
        listing = capsys.readouterr().out
        assert status in listing and GRANT.key_id in listing
        assert GRANT.application_key not in listing and code not in listing


def test_lost_local_copy_cannot_turn_into_an_unapproved_transfer(tmp_path):
    from genome_sync.storage import Corrupt
    from genome_sync.transaction import reuse_bundles

    root = tmp_path / "folder"
    (root / "results").mkdir(parents=True)
    digest = native.sha(b"old")
    queue = tmp_path / "todo.tsv"
    row = f"reused-local\tunverified\t3\t{digest}\tremote\tresults/new\tidentity\t3\t{digest}\tsource\n"
    queue.write_text(row)
    (root / "source").write_bytes(b"bad")
    with pytest.raises(Corrupt, match="new estimate"):
        reuse_bundles(root, tmp_path)
    assert queue.read_text() == row and not (root / "results/new").exists()
    (root / "source").write_bytes(b"old")
    reuse_bundles(root, tmp_path)
    assert not queue.read_bytes() and (root / "results/new").read_bytes() == b"old"
