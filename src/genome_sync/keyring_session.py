"""Run a single Linux command with a private D-Bus session and the user's login keyring."""

import subprocess
import sys
import time

import secretstorage
from secretstorage.exceptions import SecretServiceNotAvailableException

from .cli import main
from .invites import secret


def unlock():
    print("Use your Linux keyring password, or choose one on first use. Keep it for later syncs.",
          file=sys.stderr)
    password = secret("Linux keyring password (hidden): ")
    if not password:
        sys.exit("A nonempty keyring password is required.")
    subprocess.run(
        ["gnome-keyring-daemon", "--unlock", "--components=secrets"],
        input=password.encode(), check=True, capture_output=True, timeout=20,
    )
    # The daemon can start successfully even if the supplied password was wrong.
    with secretstorage.dbus_init() as bus:
        # Daemonization returns before GNOME registers the service on the new bus.
        deadline = time.monotonic() + 5
        while True:
            try:
                collection = secretstorage.get_default_collection(bus)
                break
            except SecretServiceNotAvailableException:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.05)
        if collection.is_locked():
            sys.exit("Linux keyring is locked. Check the password and try again.")


if __name__ == "__main__":
    try:
        unlock()
    except (KeyboardInterrupt, EOFError):
        sys.exit("Cancelled.")
    except Exception:  # noqa: BLE001 — never print backend diagnostics or secret input.
        sys.exit("Could not unlock the Linux keyring. Use a private terminal and check your password.")
    main()
