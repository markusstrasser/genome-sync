"""Time-limited B2 invitations. Only the encrypted grant is uploaded."""

import argparse
import base64
import hashlib
import http.client
import json
import os
import re
import stat
import sys
import time
import warnings
from contextlib import closing
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from getpass import GetPassWarning, getpass
from pathlib import Path
from urllib.parse import urlsplit

from cryptography.fernet import Fernet, InvalidToken

from .storage import BUCKET

RIGHTS = {"listBuckets", "listFiles", "readFiles"}
ISSUER_RIGHTS = {"listBuckets", "writeFiles", "shareFiles"}
PREFIX = "invitations/"
HOURS = (24, 72, 120)
DEFAULT_HOURS = 72
MAX_CODE = 900  # Leave room in a macOS terminal's canonical input line.


class Refused(Exception):
    """Safe to display without a traceback or upstream body."""


def secret(prompt):
    if not sys.stdin.isatty() or not sys.stderr.isatty():
        raise Refused("Use a private interactive terminal.")
    with warnings.catch_warnings():
        warnings.simplefilter("error", GetPassWarning)
        return getpass(prompt)


def _credentials(key_id, application_key):
    if not all(isinstance(s, str) and re.fullmatch(r"[!-~]{1,256}", s) for s in (key_id, application_key)):
        raise Refused("Invalid access information.")
    if ":" in key_id:
        raise Refused("Invalid key ID.")


@dataclass(frozen=True, repr=False)
class Grant:
    donor: str
    key_id: str
    application_key: str
    pubkeys: dict[str, str] | None = None

    def __post_init__(self):
        if not (isinstance(self.donor, str) and re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]*", self.donor)):
            raise Refused("Invalid delivery identifier.")
        _credentials(self.key_id, self.application_key)
        if self.pubkeys is not None:
            from .wire import validate_pubkeys

            try:
                validate_pubkeys(self.pubkeys)
            except Exception:  # noqa: BLE001
                raise Refused("Invalid pinned operator keys in invitation.") from None


def request(host, method, path, *, body=None, headers=None):
    """No redirects, proxy discovery, cookies, account files or response logging."""
    with closing(http.client.HTTPSConnection(host, timeout=20)) as client:
        client.request(method, path, body=body, headers=headers or {})
        response = client.getresponse()
        if response.status != 200:
            return response.status, b""
        data = response.read(65537)
        if len(data) > 65536:
            raise Refused("Unexpected B2 response.")
        return response.status, data


def _json(host, method, path, **kwargs):
    status, raw = request(host, method, path, **kwargs)
    if status != 200:
        raise Refused("B2 could not confirm access or complete the invitation. Check the keys and permissions.")
    return json.loads(raw)


def _scope(key_id, application_key, rights, prefix):
    _credentials(key_id, application_key)
    basic = base64.b64encode(f"{key_id}:{application_key}".encode()).decode()
    account = _json("api.backblazeb2.com", "GET", "/b2api/v4/b2_authorize_account",
                    headers={"Authorization": f"Basic {basic}"})
    storage = account["apiInfo"]["storageApi"]
    allowed = storage["allowed"]
    buckets = allowed["buckets"]
    if not (
        isinstance(buckets, list) and len(buckets) == 1
        and buckets[0]["id"] and buckets[0]["name"]
        and allowed["namePrefix"] == prefix
        and isinstance(allowed["capabilities"], list)
        and set(allowed["capabilities"]) == rights
    ):
        raise Refused("Check the B2 bucket, prefix and key permissions.")
    return account, storage, buckets[0]


def verify_scope(grant):
    account, _, bucket = _scope(grant.key_id, grant.application_key, RIGHTS, grant.donor + "/")
    if bucket["name"] != BUCKET:
        raise Refused("Access is not restricted to the expected delivery bucket.")
    return account.get("applicationKeyExpirationTimestamp")


def _object(key):
    return PREFIX + hashlib.sha256(key).hexdigest()


def _bucket(name):
    return isinstance(name, str) and name.lower() != BUCKET.lower() and bool(re.fullmatch(r"[A-Za-z0-9-]{6,63}", name))


class InvalidCode(Refused):
    pass


@dataclass(frozen=True, repr=False)
class Invitation:
    key: bytes
    cluster: str
    bucket: str
    token: str

    def __post_init__(self):
        if not (len(self.key) == 32 and re.fullmatch(r"[0-9]{1,8}", self.cluster)
                and _bucket(self.bucket) and re.fullmatch(r"[!-~]+", self.token)):
            raise InvalidCode("Invalid B2 invitation fields.")

    def encode(self):
        fields = f"{self.cluster}.{self.bucket}.{self.token}".encode("ascii")
        text = base64.urlsafe_b64encode(self.key + fields).decode("ascii").rstrip("=")
        code = f"GS1.{text}.END"
        if len(code) > MAX_CODE:
            raise Refused("B2 returned a token too long for the hidden terminal prompt.")
        return code

    @classmethod
    def parse(cls, code):
        code = code.strip()
        try:
            if len(code) > MAX_CODE or not re.fullmatch(r"GS1\.[A-Za-z0-9_-]+\.END", code):
                raise ValueError
            raw = base64.urlsafe_b64decode(code[4:-4] + "===")
            cluster, bucket, token = raw[32:].decode("ascii").split(".", 2)
            result = cls(raw[:32], cluster, bucket, token)
            if code != result.encode():
                raise ValueError
            return result
        except (ValueError, Refused):
            raise InvalidCode("Copy the full code from GS1. through .END on a single line.") from None

    def download(self):
        status, sealed = request(f"f{self.cluster}.backblazeb2.com", "GET",
                                 f"/file/{self.bucket}/{_object(self.key)}",
                                 headers={"Authorization": self.token, "Cache-Control": "no-store"})
        if status in (401, 403, 404):
            raise Refused("Invitation expired or unavailable. Check the code or ask the sender for a replacement.")
        if status != 200:
            raise Refused("Activation temporarily unavailable. Retry the code before it expires.")
        return sealed


def redeem(code):
    invitation = Invitation.parse(code)
    sealed = invitation.download()
    try:
        data = Fernet(base64.urlsafe_b64encode(invitation.key)).decrypt(sealed)
        record = json.loads(data)
        if time.time() >= record["expires"]:
            raise Refused("Invitation expired. Ask the sender for a replacement.")
        return Grant(**record["grant"])
    except (InvalidToken, ValueError, TypeError, KeyError, RecursionError):
        raise Refused("Invalid activation response. Check the code with the sender.") from None


def _reserve(key_id, name, expires):
    """One private local receipt per data key, even after an interrupted upload."""
    state = os.environ.get("XDG_STATE_HOME") or Path.home() / ".local/state"
    folder = Path(state) / "genome-sync" / "issued"
    if not folder.is_absolute():
        raise Refused("Use an absolute private state directory.")
    folder.mkdir(mode=0o700, exist_ok=True, parents=True)
    info = folder.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise Refused("A private invitation receipt directory is required.")
    path = folder / (hashlib.sha256(key_id.encode()).hexdigest() + ".json")
    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError:
        raise Refused("This data key has already been reserved. Use a fresh key.") from None
    with os.fdopen(fd, "w") as out:
        json.dump({"key_id": key_id, "object": name, "expires": expires}, out)
        out.flush()
        os.fsync(out.fileno())


def issue(grant, issuer_id, issuer_key, hours=DEFAULT_HOURS):
    """Check both independent scopes, upload ciphertext, then exercise the recipient path."""
    if hours not in HOURS:
        raise Refused("Choose 24, 72 or 120 hours.")
    data_expiry_ms = verify_scope(grant)
    account, storage, bucket = _scope(issuer_id, issuer_key, ISSUER_RIGHTS, PREFIX)
    api = re.fullmatch(r"https://(api[0-9]+\.backblazeb2\.com)", storage["apiUrl"])
    files = re.fullmatch(r"https://f([0-9]{1,8})\.backblazeb2\.com", storage["downloadUrl"])
    if not api or not files or not _bucket(bucket["name"]):
        raise Refused("Use a separate private B2 invitation bucket and standard B2 endpoints.")
    bucket_id = bucket["id"]

    def post(operation, **params):
        return _json(api[1], "POST", f"/b2api/v4/b2_{operation}",
                     headers={"Authorization": account["authorizationToken"], "Content-Type": "application/json"},
                     body=json.dumps({"bucketId": bucket_id, **params}).encode())

    buckets = post("list_buckets", accountId=account["accountId"])["buckets"]
    if not (len(buckets) == 1 and buckets[0]["bucketId"] == bucket_id
            and buckets[0]["bucketName"] == bucket["name"] and buckets[0]["bucketType"] == "allPrivate"):
        raise Refused("The invitation bucket must be private.")
    upload = post("get_upload_url")
    url = urlsplit(upload["uploadUrl"])
    if not (upload["bucketId"] == bucket_id and url.scheme == "https"
            and re.fullmatch(r"[A-Za-z0-9.-]+\.backblaze(b2)?\.com", url.netloc)
            and url.path == "/b2api/v4/b2_upload_file" and not url.fragment):
        raise Refused("Invalid B2 upload destination.")
    key = os.urandom(32)
    name = _object(key)
    duration = hours * 3600
    expires = int(time.time()) + duration
    if data_expiry_ms is not None and data_expiry_ms <= expires * 1000:
        raise Refused("Use a data key valid beyond the invitation deadline.")
    _reserve(grant.key_id, name, expires)
    grant_payload = asdict(grant)
    if grant_payload.get("pubkeys") is None:
        grant_payload.pop("pubkeys", None)
    data = json.dumps({"expires": expires, "grant": grant_payload}).encode()
    sealed = Fernet(base64.urlsafe_b64encode(key)).encrypt(data)
    sha1 = hashlib.sha1(sealed, usedforsecurity=False).hexdigest()
    result = _json(url.netloc, "POST", url.path + ("?" + url.query if url.query else ""), body=sealed,
                   headers={"Authorization": upload["authorizationToken"], "Content-Type": "application/octet-stream",
                            "X-Bz-File-Name": name, "X-Bz-Content-Sha1": sha1})
    if not (result["bucketId"] == bucket_id and result["fileName"] == name
            and result["contentLength"] == len(sealed) and result["contentSha1"] == sha1 and result["fileId"]):
        raise Refused("B2 did not confirm the encrypted invitation.")
    auth = post("get_download_authorization", fileNamePrefix=name, validDurationInSeconds=duration)
    if (auth["bucketId"] != bucket_id or auth["fileNamePrefix"] != name
            or auth["authorizationToken"] in (account["authorizationToken"], upload["authorizationToken"])):
        raise Refused("B2 returned an unexpected download authorization.")
    code = Invitation(key, files[1], bucket["name"], auth["authorizationToken"]).encode()
    if Invitation.parse(code).download() != sealed or time.time() >= expires:
        raise Refused("The B2 invitation readback did not match.")
    return code, expires


def operator(args):
    parser = argparse.ArgumentParser(prog="genome-sync invite", description="Create a time-limited B2 invitation")
    parser.add_argument("--hours", type=int, choices=HOURS, default=DEFAULT_HOURS,
                        help="activation window in hours (default 72)")
    parser.add_argument("--pubkeys", default=None,
                        help="pinned operator public keys JSON object (or @path/to/operator-keys.json); "
                             "defaults to configured operator keys and fails closed if none exist")
    opts = parser.parse_args(args)
    try:
        if not sys.stdout.isatty():
            raise Refused("Use a private terminal. Do not redirect invitations.")
        from . import store, wire
        from .storage import Refused as StorageRefused

        if opts.pubkeys:
            raw_keys = Path(opts.pubkeys[1:]).read_text(encoding="utf-8") if opts.pubkeys.startswith("@") else opts.pubkeys
            pubkeys = json.loads(raw_keys)
            try:
                wire.validate_pubkeys(pubkeys)
            except StorageRefused as exc:
                raise Refused(f"Invalid --pubkeys: {exc}") from None
        else:
            try:
                pubkeys = store.resolve_pubkeys()
            except StorageRefused:
                raise Refused(
                    "Pinned operator public keys are required; pass --pubkeys @operator-keys.json "
                    "(or configure GENOME_SYNC_OPERATOR_KEYS / operator-keys.json)."
                ) from None
        grant = Grant(
            secret("Confirmed delivery ID: "),
            secret("New data key ID: "),
            secret("Data application key: "),
            pubkeys=pubkeys,
        )
        issuer_id = secret("Invitation bucket key ID: ")
        issuer_key = secret("Invitation bucket application key: ")
        code, expires = issue(grant, issuer_id, issuer_key, opts.hours)
        print("Anyone with this code can activate until", datetime.fromtimestamp(expires, UTC).isoformat())
        print(code)
    except Refused as exc:
        parser.exit(1, f"{exc}\n")
    except (Exception, KeyboardInterrupt):  # noqa: BLE001 — no upstream secrets or traceback.
        parser.exit(1, "Invitation failed. Check the receipt and revoke any abandoned data key before retrying.\n")
