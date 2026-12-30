"""The donor's saved setup: destination and scoped read-only B2 access in one 0600 file."""

from __future__ import annotations

import os
from dataclasses import asdict, dataclass, field
from pathlib import Path

from . import storage
from .storage import Refused, decode, encode, put, require

SCHEMA = "genome-sync-config/v5"
BASH_SCHEMA = "genome-sync-config/v4"  # Its access was in the credential store of the system.
SECTIONS = ("", "results", "lab")


@dataclass(frozen=True)
class Config:
    donor: str
    destination: str
    key_id: str = field(default="", repr=False)
    application_key: str = field(default="", repr=False)
    only: str = ""  # "" means results and lab

    @property
    def has_access(self) -> bool:
        return bool(self.key_id and self.application_key)


def folder() -> Path:
    base = os.environ.get("XDG_CONFIG_HOME")
    root = Path(base) if base else Path.home() / ".config"
    require(root.is_absolute(), "XDG_CONFIG_HOME must be an absolute path")
    return root / "genome-sync"


def path() -> Path:
    return folder() / "config.json"


def load() -> Config | None:
    file = path()
    try:
        raw = file.read_bytes()
    except FileNotFoundError:
        return None
    # Restored backups and dotfiles checkouts lose the private mode. Windows has no such mode: it
    # always reports 0o666, and the user profile folder keeps other accounts out.
    if not storage.WINDOWS and file.stat().st_mode & 0o077:
        file.chmod(0o600)
    try:
        doc = decode(raw)
        schema = doc.pop("schema_version")
        if schema == BASH_SCHEMA:  # Without access, but a renewal keeps the donor, the folder and the choice.
            skipped = doc.pop("exclude")
            doc["only"] = doc["only"] or {"": "", "lab": "results", "results": "lab"}[skipped]
        else:
            require(schema == SCHEMA, "unsupported schema")
        saved = Config(**doc)
        require(
            all(isinstance(value, str) for value in asdict(saved).values())
            and saved.donor
            and Path(saved.destination).is_absolute()
            and saved.only in SECTIONS,
            "invalid field",
        )
    except (Refused, AttributeError, KeyError, TypeError) as exc:
        raise Refused(f"cannot read {file}; run genome-sync activate with a fresh invitation") from exc
    return saved


def save(saved: Config) -> None:
    """Replace the file a symlink points to, so that a dotfiles manager keeps its link."""
    put(path().resolve(), encode({"schema_version": SCHEMA, **asdict(saved)}) + b"\n", mode=0o600)
