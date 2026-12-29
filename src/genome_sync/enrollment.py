"""Interactive enrollment. Only the shell caller reads the private stdout pipe."""

import fcntl
import hashlib
import json
import os
import secrets
import stat
import sys
from dataclasses import asdict
from pathlib import Path

import keyring

from .credentials import secure
from .invites import Grant, InvalidCode, Refused, redeem, secret, verify_scope
from .storage import exists, put, read

PENDING = "org.synthoria.genome-sync.pending"


def bind_folder(config, folder, key_id):
    """Remember a fresh destination across cancellation, never adopt an unrelated journal."""
    marker = config / "pending-folder"
    info = folder.stat()
    identity = hashlib.sha256(os.fsencode(f"{key_id}:{info.st_dev}:{info.st_ino}:{folder}")).digest()
    if exists(marker) and read(marker) == identity:
        return
    if any(item.name != ".DS_Store" for item in folder.iterdir()):
        raise Refused("Choose a fresh empty folder. Your previous download is unchanged.")
    put(marker, identity)


def check_storage(store):
    """Round trip one random entry without touching the installed account."""
    probe = secrets.token_hex(16)
    store.set_password(PENDING, probe, probe)
    try:
        if store.get_password(PENDING, probe) != probe:
            raise Refused("Could not verify secure storage. Your code was not used.")
    finally:
        store.delete_password(PENDING, probe)


def doctor():
    try:
        store = keyring.get_keyring()
        if not secure(store):
            raise Refused()
        check_storage(store)
    except Exception:  # noqa: BLE001 — backend messages may contain private data.
        hint = "Unlock Keychain." if sys.platform == "darwin" else (
            "Unlock Secret Service or KWallet. On headless Linux try genome-sync --unlock doctor."
        )
        sys.exit(f"Secure storage unavailable. {hint}")
    print("Secure storage works. No invitation or network needed for this check.")


def enroll(store, account, existing, *, replace=False, resume_only=False):
    if not secure(store):
        raise Refused("Secure storage unavailable. Run genome-sync doctor.")
    saved = store.get_password(PENDING, account)
    if resume_only and not saved:
        raise Refused("No pending setup. Run genome-sync to start again.")
    if saved and replace:
        print("Resume the previous setup? [Y/n] ", end="", file=sys.stderr, flush=True)
        replace = input().strip().lower() in ("n", "no")
    if not saved or replace:
        check_storage(store)
        while True:
            try:
                grant = redeem(secret("Activation code (hidden): "))
                break
            except InvalidCode as exc:
                print(exc, file=sys.stderr)
        if existing and existing != grant.donor:
            raise Refused("This invitation is for another profile. Contact the operator. Your profile is unchanged.")
        if saved:
            # Do not displace an earlier pending setup with an unusable replacement.
            verify_scope(grant)
        encoded = json.dumps(asdict(grant))
        try:
            store.set_password(PENDING, account, encoded)
            if store.get_password(PENDING, account) != encoded:
                raise Refused("Could not save access. Retry the code before expiry.")
        except (Exception, KeyboardInterrupt):
            if saved:
                store.set_password(PENDING, account, saved)
            raise
        if saved:
            return grant
    else:
        grant = Grant(**json.loads(saved))
        if existing and existing != grant.donor:
            raise Refused("The pending invitation belongs to another profile.")
        print("Resuming setup with saved access.", file=sys.stderr)
    # First activation is resumable even if verification is interrupted until after expiry.
    verify_scope(grant)
    return grant


def main():
    action, root, expected = sys.argv[1:]
    config = Path(root)
    config.mkdir(mode=0o700, parents=True, exist_ok=True)
    info = config.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise Refused("A private configuration directory is required.")
    if sys.stdout.isatty() or not sys.stdin.isatty() or not sys.stderr.isatty():
        raise Refused("Run genome-sync in a private terminal.")
    account = hashlib.sha256(os.fsencode(config.resolve())).hexdigest()
    store = keyring.get_keyring()
    fd = os.open(config / "activation.lock", os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if action in ("folder", "finish"):
            if not secure(store):
                raise Refused("Unlock your system credential store.")
            pending = store.get_password(PENDING, account)
            if not pending:
                raise Refused("Run genome-sync to restart setup.")
            key_id = Grant(**json.loads(pending)).key_id
            if action == "folder":
                bind_folder(config, Path(expected), key_id)
            elif key_id == expected:
                store.delete_password(PENDING, account)
                (config / "pending-folder").unlink(missing_ok=True)
            return
        grant = enroll(store, account, expected, replace=action == "replace", resume_only=action == "resume")
        pubkeys_line = json.dumps(grant.pubkeys, sort_keys=True, separators=(",", ":")) if grant.pubkeys else ""
        print(grant.donor, grant.key_id, grant.application_key, pubkeys_line, sep="\n")


if __name__ == "__main__":
    try:
        main()
    except Refused as exc:
        sys.exit(str(exc))
    except (KeyboardInterrupt, EOFError):
        sys.exit("Setup cancelled. Run genome-sync to resume.")
    except Exception:  # noqa: BLE001 — no credential errors or backend detail in the terminal.
        sys.exit("Could not finish activation. Check your credential store and connection. "
                 "Run genome-sync again. If prompted, reuse your code before it expires.")
