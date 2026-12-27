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
from .invites import Grant, Refused, redeem, secret, verify_scope

PENDING = "org.synthoria.genome-sync.pending"


def activation_host():
    # A distribution pins its own responder. Source installs can specify a trusted host.
    pin = Path(__file__).with_name("activation-host")
    host = pin.read_text().strip() if pin.is_file() else os.environ.get("GENOME_SYNC_ACTIVATION_HOST")
    if not host:
        raise Refused("Activation host is not configured. Use the installer from your invitation.")
    return host


def enroll(store, account, existing, *, replace=False, resume_only=False):
    if not secure(store):
        raise Refused("Unlock or install a supported system credential store first.")
    saved = store.get_password(PENDING, account)
    if resume_only and not saved:
        raise Refused("No pending setup. Run genome-sync to start again.")
    if saved and replace:
        print("Resume the previous setup? [Y/n] ", end="", file=sys.stderr, flush=True)
        replace = input().strip().lower() in ("n", "no")
    if not saved or replace:
        host = activation_host()
        probe = secrets.token_hex(16)
        store.set_password(PENDING, probe, probe)
        try:
            if store.get_password(PENDING, probe) != probe:
                raise Refused("Could not verify secure storage. Your code was not used.")
        finally:
            store.delete_password(PENDING, probe)
        code = secret("Activation code (hidden): ")
        grant = redeem(host, code)
        if existing and existing != grant.donor:
            raise Refused("This invitation is for another profile. Contact the operator. Your profile is unchanged.")
        saved = json.dumps(asdict(grant))
        store.set_password(PENDING, account, saved)
        if store.get_password(PENDING, account) != saved:
            raise Refused("Could not save the invitation. Contact the operator for reissue.")
    else:
        grant = Grant(**json.loads(saved))
        if existing and existing != grant.donor:
            raise Refused("The pending invitation belongs to another profile.")
        print("Resuming setup with saved access.", file=sys.stderr)
    # A temporary storage outage here must not cost another invitation.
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
        if action == "finish":
            if not secure(store):
                raise Refused("Unlock your system credential store.")
            pending = store.get_password(PENDING, account)
            if pending and Grant(**json.loads(pending)).key_id == expected:
                store.delete_password(PENDING, account)
            return
        grant = enroll(store, account, expected, replace=action == "replace", resume_only=action == "resume")
        print(grant.donor, grant.key_id, grant.application_key, sep="\n")


if __name__ == "__main__":
    try:
        main()
    except Refused as exc:
        sys.exit(str(exc))
    except (KeyboardInterrupt, EOFError):
        sys.exit("Setup cancelled. Run genome-sync to resume.")
    except Exception:  # noqa: BLE001 — no credential errors or backend detail in the terminal.
        sys.exit("Could not finish activation. Check your credential store and connection. "
                 "Retry setup. If the code was consumed, contact the operator for reissue.")
