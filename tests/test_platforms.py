"""Synthetic storage and platform checks. Never use the developer's keyring."""

import os
import shutil
import sys
from pathlib import Path
from types import SimpleNamespace

import pexpect
import pytest
from test_invites import Store

from genome_sync import cli, enrollment


@pytest.mark.parametrize("platform", ["win32", "cygwin", "linux"])
def test_unsupported_windows_stops_before_update(monkeypatch, platform):
    monkeypatch.setattr(sys, "platform", platform)
    monkeypatch.setattr(os, "uname", lambda: SimpleNamespace(release="4.4.0-Microsoft"))
    monkeypatch.setattr(cli, "_refresh_from_source", lambda: pytest.fail("attempted a network update"))
    with pytest.raises(SystemExit, match="WSL2"):
        cli.main()


@pytest.mark.parametrize("backend", ["secure", "untrusted", "broken"])
def test_doctor_offline_with_no_saved_account_access(monkeypatch, capsys, backend):
    store = Store()
    store.values[enrollment.PENDING, "existing"] = "unchanged"
    original = store.get_password

    def get(service, account):
        assert account != "existing"
        return None if backend == "broken" else original(service, account)

    monkeypatch.setattr(sys, "argv", ["genome-sync", "doctor"])
    monkeypatch.setattr(cli, "_refresh_from_source", lambda: pytest.fail("attempted a network update"))
    monkeypatch.setattr(enrollment, "secret", lambda _: pytest.fail("prompted for a code"))
    monkeypatch.setattr(enrollment.keyring, "get_keyring", lambda: store)
    monkeypatch.setattr(enrollment, "secure", lambda _: backend != "untrusted")
    monkeypatch.setattr(store, "get_password", get)
    with pytest.raises(SystemExit) as result:
        cli.main()
    assert store.values == {(enrollment.PENDING, "existing"): "unchanged"}
    if backend == "secure":
        assert result.value.code == 0
        assert "Secure storage works" in capsys.readouterr().out
    else:
        assert "Secure storage unavailable" in str(result.value)


@pytest.mark.skipif(sys.platform != "linux", reason="Linux Secret Service")
def test_linux_keyring_survives_a_new_private_session(tmp_path):
    if "GENOME_SYNC_TEST_PACKAGE" not in os.environ and not shutil.which("gnome-keyring-daemon"):
        pytest.skip("local machine lacks GNOME Keyring")
    binary = Path(os.environ.get("GENOME_SYNC_TEST_PACKAGE", Path(sys.executable).parent / "genome-sync"))
    runtime = tmp_path / "runtime"
    runtime.mkdir(mode=0o700)
    env = {
        "HOME": str(tmp_path), "XDG_RUNTIME_DIR": str(runtime),
        "PATH": os.environ["PATH"], "LANG": "C.UTF-8",
    }
    if "LD_LIBRARY_PATH" in os.environ:
        env["LD_LIBRARY_PATH"] = os.environ["LD_LIBRARY_PATH"]
    for password, success in [("synthetic-local", True), ("incorrect-test", False), ("synthetic-local", True)]:
        child = pexpect.spawn(str(binary), ["--unlock", "doctor"], env=env, encoding="utf-8", timeout=30)
        try:
            child.expect_exact("Linux keyring password (hidden): ")
            child.sendline(password)
            child.expect(pexpect.EOF)
            output = child.before
        finally:
            child.close(force=True)
        assert password not in output
        assert "Activation code" not in output
        assert child.exitstatus == (0 if success else 1), output
        assert ("Secure storage works" if success else "keyring is locked") in output

    if "GENOME_SYNC_TEST_PACKAGE" in os.environ:
        # The actual package must reach the private prompt without uv, credentials or B2.
        child = pexpect.spawn(str(binary), ["--unlock"], env=env, encoding="utf-8", timeout=30)
        try:
            child.expect_exact("Linux keyring password (hidden): ")
            child.sendline("synthetic-local")
            child.expect_exact("Activation code (hidden): ")
            child.sendeof()
            child.expect_exact("Setup cancelled.")
            child.expect(pexpect.EOF)
        finally:
            child.close(force=True)
        assert child.exitstatus == 1
