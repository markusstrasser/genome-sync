"""Private reader snapshots must be isolated, verified and disposable."""

import os
import stat

import pytest

from genome_sync import storage


@pytest.mark.parametrize("stream", [False, True])
def test_snapshot_is_independent_and_requires_no_durable_writes(tmp_path, monkeypatch, stream):
    source, target = tmp_path / "input", tmp_path / "private"
    source.write_bytes(b"before")
    if stream:
        monkeypatch.setattr(storage, "_clone", lambda *_: False)
    monkeypatch.setattr(storage, "sync", lambda *_: pytest.fail("durability barrier"))
    storage.private_copy(source, target, storage.sha(b"before"))
    assert not source.samefile(target)
    assert stat.S_IMODE(target.stat().st_mode) == 0o400
    source.write_bytes(b"after!")
    assert target.read_bytes() == b"before"
    with pytest.raises(FileExistsError):
        storage.private_copy(source, target, storage.sha(b"after!"))
    assert target.read_bytes() == b"before"


@pytest.mark.parametrize("stream", [False, True])
def test_verify_captured_bytes_even_when_source_matches(tmp_path, monkeypatch, stream):
    source, target = tmp_path / "input", tmp_path / "private"
    source.write_bytes(b"original")

    def corrupt_clone(fd, parent, name):
        with os.fdopen(os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=parent), "wb") as f:
            f.write(b"modified")
        return True

    if stream:
        monkeypatch.setattr(storage, "_clone", lambda *_: False)
        monkeypatch.setattr(storage.shutil, "copyfileobj", lambda src, out, size: out.write(b"modified"))
    else:
        monkeypatch.setattr(storage, "_clone", corrupt_clone)
    with pytest.raises(storage.Corrupt, match="SHA-256 mismatch input"):
        storage.private_copy(source, target, storage.sha(b"original"))
    assert not target.exists()
    assert source.read_bytes() == b"original"


def test_reader_snapshot_rejects_links(tmp_path):
    source, alias, target = tmp_path / "input", tmp_path / "alias", tmp_path / "private"
    source.write_bytes(b"original")
    alias.symlink_to(source)
    with pytest.raises(OSError):
        storage.private_copy(alias, target, storage.sha(b"original"))
    alias.unlink()
    alias.hardlink_to(source)
    with pytest.raises(storage.Refused, match="unsafe file"):
        storage.private_copy(alias, target, storage.sha(b"original"))
    assert not target.exists()
