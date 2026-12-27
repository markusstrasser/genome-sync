"""One-use invitations. The HTTPS responder can only consume sealed records."""

import argparse
import base64
import hashlib
import http.client
import json
import os
import re
import sqlite3
import stat
import sys
import time
import warnings
from contextlib import closing, contextmanager
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from getpass import GetPassWarning, getpass
from pathlib import Path

from cryptography.fernet import Fernet, InvalidToken

from .activation import BUCKET

RIGHTS = {"listBuckets", "listFiles", "readFiles"}
LIFETIME = 24 * 60 * 60
PATH = "/v1/redeem"


class Refused(Exception):
    """Safe to display without a traceback or upstream body."""


def secret(prompt):
    if not sys.stdin.isatty() or not sys.stderr.isatty():
        raise Refused("Use a private interactive terminal.")
    with warnings.catch_warnings():
        warnings.simplefilter("error", GetPassWarning)
        return getpass(prompt)


@dataclass(frozen=True, repr=False)
class Grant:
    donor: str
    key_id: str
    application_key: str

    def __post_init__(self):
        if not (isinstance(self.donor, str) and re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]*", self.donor)):
            raise Refused("Invalid delivery identifier.")
        if not all(isinstance(s, str) and re.fullmatch(r"[!-~]{1,256}", s) for s in (self.key_id, self.application_key)):
            raise Refused("Invalid access information.")
        if ":" in self.key_id:
            raise Refused("Invalid key ID.")


def request(host, method, path, *, body=None, headers=None):
    """No redirects, proxy discovery, query parameters, cookies or response logging."""
    with closing(http.client.HTTPSConnection(host, timeout=20)) as client:
        client.request(method, path, body=body, headers=headers or {})
        response = client.getresponse()
        if response.status != 200:
            return response.status, b""
        data = response.read(16385)
        if len(data) > 16384:
            raise Refused("Unexpected server response.")
        return response.status, data


def verify_scope(grant):
    basic = base64.b64encode(f"{grant.key_id}:{grant.application_key}".encode()).decode()
    status, raw = request("api.backblazeb2.com", "GET", "/b2api/v4/b2_authorize_account",
                          headers={"Authorization": f"Basic {basic}"})
    if status != 200:
        raise Refused("Could not confirm access. Check your connection or contact the operator.")
    allowed = json.loads(raw)["apiInfo"]["storageApi"]["allowed"]
    buckets = allowed["buckets"]
    if not (
        isinstance(buckets, list) and len(buckets) == 1
        and buckets[0]["name"] == BUCKET and buckets[0]["id"]
        and allowed["namePrefix"] == grant.donor + "/"
        and isinstance(allowed["capabilities"], list)
        and set(allowed["capabilities"]) == RIGHTS
    ):
        raise Refused("Access is not restricted to the expected delivery.")


def _lookup(key):
    return hashlib.sha256(key).hexdigest()


def redeem(host, code):
    """The one-use code stays on this computer. Only the lookup digest goes over HTTPS."""
    if not re.fullmatch(r"[A-Za-z0-9.-]+(?::[0-9]{1,5})?", host):
        raise Refused("Invalid activation host.")
    try:
        key = base64.b32decode(code.strip().replace("-", "").upper() + "====")
        if len(key) != 32:
            raise ValueError
    except (ValueError, UnicodeError):
        raise Refused("Invalid activation code. Copy the entire code from the invitation.") from None
    status, sealed = request(host, "POST", PATH, body=_lookup(key).encode("ascii"),
                             headers={"Content-Type": "text/plain", "Cache-Control": "no-store"})
    if status != 200:
        raise Refused("Activation unavailable. Check your code. For an expired or used code contact the operator.")
    try:
        return Grant(**json.loads(Fernet(base64.urlsafe_b64encode(key)).decrypt(sealed)))
    except (InvalidToken, ValueError, TypeError, RecursionError):
        raise Refused("Invalid activation response. Contact the operator for a new invitation.") from None


@contextmanager
def database(folder, *, create=False):
    """One persistent private directory on the responder host. Never restore old grants."""
    if not folder.is_absolute():
        raise Refused("Set GENOME_SYNC_INVITE_DIR to an absolute private directory.")
    if create:
        folder.mkdir(mode=0o700, exist_ok=True)
    path = folder / "invites.sqlite3"
    for item, kind in ((folder, stat.S_ISDIR), (path, stat.S_ISREG)):
        if create and item == path:
            try:
                os.close(os.open(item, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600))
            except FileExistsError:
                pass
        info = item.lstat()
        if not kind(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise Refused("Private invitation storage required.")
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        db.execute("PRAGMA synchronous = FULL")
        db.execute("PRAGMA secure_delete = ON")
        if create:
            db.execute("""CREATE TABLE IF NOT EXISTS invitations (
                digest TEXT PRIMARY KEY, sealed BLOB, key_id TEXT UNIQUE NOT NULL,
                expires INTEGER NOT NULL, consumed INTEGER)""")
        with db:
            db.execute("BEGIN IMMEDIATE")
            now = int(time.time())
            db.execute("UPDATE invitations SET sealed=NULL WHERE expires<=? AND sealed IS NOT NULL", (now,))
            yield db, now


def issue(folder, grant):
    verify_scope(grant)
    key = os.urandom(32)
    sealed = Fernet(base64.urlsafe_b64encode(key)).encrypt(json.dumps(asdict(grant)).encode())
    with database(folder, create=True) as (db, now):
        expires = now + LIFETIME
        db.execute("INSERT INTO invitations VALUES (?,?,?,?,NULL)",
                   (_lookup(key), sealed, grant.key_id, expires))
    raw = base64.b32encode(key).decode().rstrip("=")
    return "-".join(raw[i:i+4] for i in range(0, len(raw), 4)), expires


def consume(folder, digest):
    with database(folder) as (db, now):
        row = db.execute("SELECT sealed FROM invitations WHERE digest=? AND expires>? AND sealed IS NOT NULL",
                         (digest, now)).fetchone()
        if row:
            db.execute("UPDATE invitations SET consumed=?, sealed=NULL WHERE digest=?", (now, digest))
    # The transaction must have committed before a single response byte can escape.
    return row[0] if row else None


def directory():
    return Path(os.environ.get("GENOME_SYNC_INVITE_DIR", ""))


def application(environ, start_response):
    """WSGI. Terminate HTTPS and enforce body, timeout and rate limits at the proxy."""
    data = b""
    status = "404 Not Found"
    if (environ.get("REQUEST_METHOD") == "POST" and environ.get("PATH_INFO") == PATH
            and not environ.get("QUERY_STRING") and environ.get("CONTENT_LENGTH") == "64"
            and environ.get("CONTENT_TYPE") == "text/plain" and not environ.get("HTTP_TRANSFER_ENCODING")):
        try:
            digest = environ["wsgi.input"].read(64)
            if re.fullmatch(b"[a-f0-9]{64}", digest):
                data = consume(directory(), digest.decode()) or b""
                if data:
                    status = "200 OK"
        except (OSError, sqlite3.Error, Refused):
            status = "503 Service Unavailable"
    start_response(status, [("Content-Type", "application/octet-stream"),
                            ("Cache-Control", "no-store"), ("Content-Length", str(len(data)))])
    return [data]


def operator(args):
    parser = argparse.ArgumentParser(prog="genome-sync invite", description="Private operator terminal on the activation host")
    parser.add_argument("--list", action="store_true", help="reconcile issued keys, including expired or spent invitations")
    opts = parser.parse_args(args)
    try:
        if not sys.stdout.isatty():
            raise Refused("Use a private terminal. Do not redirect invitations.")
        if opts.list:
            with database(directory()) as (db, _):
                for key, expires, spent, active in db.execute(
                    "SELECT key_id, expires, consumed, sealed IS NOT NULL FROM invitations ORDER BY expires"
                ):
                    state = "redeemed" if spent is not None else "pending" if active else "expired"
                    print(f"{key}  {state}  expires {datetime.fromtimestamp(expires, UTC).isoformat()}")
            return
        grant = Grant(secret("Confirmed delivery ID: "), secret("New scoped key ID: "), secret("Scoped application key: "))
        code, expires = issue(directory(), grant)
        print(f"One-time activation code (expires {datetime.fromtimestamp(expires, UTC).isoformat()})\n{code}")
    except Refused as exc:
        parser.exit(1, f"{exc}\n")
    except sqlite3.IntegrityError:
        parser.exit(1, "This key already has an invitation. Issue a new scoped key.\n")
    except (Exception, KeyboardInterrupt):  # noqa: BLE001 — no upstream secret or traceback.
        parser.exit(1, "Invitation operation failed. Reconcile key status before retrying.\n")
