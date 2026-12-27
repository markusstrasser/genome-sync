"""Shared OS store policy for installation, enrollment and the unattended reader."""

import json
import os
import sys

import keyring
from keyring.errors import KeyringError, PasswordDeleteError


def secure(candidate):
    module = type(candidate).__module__
    if module in {
        "keyring.backends.macOS",
        "keyring.backends.Windows",
        "keyring.backends.SecretService",
        "keyring.backends.kwallet",
    }:
        return True
    children = getattr(candidate, "backends", ())
    return bool(children) and all(secure(child) for child in children)


if __name__ == "__main__":
    operation, service, donor = sys.argv[1:]
    backend = keyring.get_keyring()
    backend_name = f"{type(backend).__module__}.{type(backend).__qualname__}"
    if not secure(backend):
        raise SystemExit(
            "no supported secure OS credential store is available "
            f"(detected {backend_name}); unlock/install Keychain, Credential Locker, "
            "Secret Service, or KWallet, then rerun setup"
        )

    try:
        if operation == "set":
            key_id = os.environ.get("GENOME_SYNC_KEY_ID", "")
            application_key = os.environ.get("GENOME_SYNC_APPLICATION_KEY", "")
            if not key_id or not application_key:
                raise SystemExit("missing credentials for secure storage")
            keyring.set_password(
                service,
                donor,
                json.dumps(
                    {"key_id": key_id, "application_key": application_key},
                    sort_keys=True,
                    separators=(",", ":"),
                ),
            )
            check = json.loads(keyring.get_password(service, donor) or "{}")
            if check != {"key_id": key_id, "application_key": application_key}:
                raise SystemExit("Could not verify saved access.")
        elif operation == "get":
            encoded = keyring.get_password(service, donor)
            if encoded is None:
                raise SystemExit("No saved access. Run genome-sync activate with a fresh invitation.")
            payload = json.loads(encoded)
            key_id = payload.get("key_id")
            application_key = payload.get("application_key")
            if not isinstance(key_id, str) or not key_id or not isinstance(application_key, str) or not application_key:
                raise SystemExit("stored genome-sync credential is malformed")
            print(key_id)
            print(application_key, end="")
        elif operation == "status":
            present = keyring.get_password(service, donor) is not None
            print(f"credential_backend={backend_name}")
            print(f"credential_present={str(present).lower()}")
        elif operation == "delete":
            try:
                keyring.delete_password(service, donor)
            except PasswordDeleteError:
                pass
        else:
            raise SystemExit(f"unsupported credential operation: {operation}")
    except (KeyringError, ValueError, TypeError):
        raise SystemExit("Could not access the OS credential store.") from None
