"""Unsupported systems, the offline doctor and a real console process on every platform."""

import os
import sys
from types import SimpleNamespace

import pytest
from conftest import run_cli

from genome_sync import cli, config


@pytest.mark.parametrize("platform", ["win32", "cygwin", "linux"])
def test_unsupported_windows_stops_before_update(monkeypatch, platform):
    monkeypatch.setattr(sys, "platform", platform)
    monkeypatch.setattr(os, "uname", lambda: SimpleNamespace(release="4.4.0-Microsoft"))
    monkeypatch.setattr(cli, "_refresh_from_source", lambda: pytest.fail("attempted a network update"))
    with pytest.raises(SystemExit, match="WSL2"):
        cli.main([])


def test_wsl2_refuses_a_windows_drive(monkeypatch):
    monkeypatch.setattr(cli, "_is_wsl", lambda: True)
    with pytest.raises(cli.Refused, match="Linux home"):
        cli._folder("/mnt/c/Users/me/Genome")
    assert cli._folder("/mnt/data/Genome").name == "Genome"


def test_doctor_checks_config_folder_and_duckdb_offline(fake_genome_sync, monkeypatch):
    client = fake_genome_sync
    monkeypatch.setenv("XDG_CONFIG_HOME", client.environment["XDG_CONFIG_HOME"])
    monkeypatch.setattr(cli, "_refresh_from_source", lambda: pytest.fail("attempted a network update"))
    fresh = run_cli(client, "doctor")
    assert fresh.returncode == 0 and "not activated yet" in fresh.stdout, fresh.stdout
    assert "DuckDB" in fresh.stdout and not client.config_file.exists()

    config.save(config.Config("tester", str(client.destination), "id", "secret-key"))
    ready = run_cli(client, "doctor")
    assert ready.returncode == 0 and "(activated)" in ready.stdout and "secret-key" not in ready.stdout

    client.destination.write_text("a file, not a folder")
    broken = run_cli(client, "doctor")
    assert broken.returncode == 1 and "FAILED  folder" in broken.stdout and "ok      database" in broken.stdout
