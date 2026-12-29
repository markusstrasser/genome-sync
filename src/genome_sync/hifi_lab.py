"""Assess installed HiFi lab read files (`delivery-wire-v1` manifest `labs[]`)."""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .storage import Refused, canonical, check, exists, require


@dataclass(frozen=True)
class LabAssessment:
    status: str
    reason: str | None = None
    reads_rel: str | None = None
    index_rel: str | None = None
    assay_id: str | None = None


def _safe_lab_rel(rel: str) -> bool:
    try:
        return canonical(rel) == rel and bool(re.fullmatch(r"[A-Za-z0-9._/-]+", rel))
    except Refused:
        return False


def _hifi_assay_id(manifest: dict[str, Any], assay_id: str | None = None) -> str:
    hifi = [a["assay_id"] for a in manifest.get("assays", []) if a.get("platform") == "pacbio_hifi"]
    if assay_id is not None:
        require(assay_id in hifi, "not a HiFi assay")
        return assay_id
    require(len(hifi) == 1, "HiFi assay ID required")
    return hifi[0]


def assess_lab(
    root: Path,
    manifest: dict[str, Any],
    *,
    assay_id: str | None = None,
    verify_hashes: bool = False,
    require_present: bool = False,
    withdrawn: bool = False,
) -> LabAssessment:
    """Assess installed HiFi read/index files against the verified `delivery-wire-v1` manifest."""
    name = _hifi_assay_id(manifest, assay_id)
    entries = [item for item in manifest.get("labs", []) if item.get("assay_id") == name]
    if not entries:
        return LabAssessment("absent" if not require_present else "invalid", reason=None if not require_present else "no HiFi lab files in manifest", assay_id=name)
    if withdrawn:
        return LabAssessment("withdrawal_review", reason="raw HiFi files require withdrawal review", assay_id=name)

    reads_rel: str | None = None
    index_rel: str | None = None
    missing = False
    for entry in entries:
        local_path = entry["local_path"]
        idx_path = entry.get("index_local_path")
        if not _safe_lab_rel(local_path):
            return LabAssessment("invalid", reason="unsafe HiFi lab path", assay_id=name)
        target = root / local_path
        if not exists(target):
            missing = True
            continue
        if verify_hashes:
            try:
                check(target, entry["sha256"], entry["bytes"])
            except (Refused, OSError) as exc:
                return LabAssessment("invalid", reason=str(exc), assay_id=name)
        if idx_path is not None:
            if not _safe_lab_rel(idx_path):
                return LabAssessment("invalid", reason="unsafe HiFi lab index path", assay_id=name)
            idx_target = root / idx_path
            if not exists(idx_target):
                missing = True
                continue
            if verify_hashes:
                try:
                    check(idx_target, entry["index_sha256"], entry["index_bytes"])
                except (Refused, OSError) as exc:
                    return LabAssessment("invalid", reason=str(exc), assay_id=name)
        if reads_rel is None and local_path.endswith((".cram", ".bam")):
            reads_rel = local_path
            index_rel = idx_path

    if missing:
        return LabAssessment("incomplete", reason="incomplete HiFi lab install", assay_id=name)
    if reads_rel is not None:
        return LabAssessment("reads", reads_rel=reads_rel, index_rel=index_rel, assay_id=name)
    return LabAssessment("present", assay_id=name)
