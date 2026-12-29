"""Bind the optional report and its unsigned evidence to the signed generation."""

import csv
import io

from .storage import (
    DB,
    Refused,
    decode,
    encode,
    hexdigest,
    read,
    require,
    source_path,
)

REPORT_RECORDS = {"report_items.json", "claim_manifest.json", "claim_manifest.sig.json"}
_REPORT = {"agent_index.json", "donor_report.txt"} | REPORT_RECORDS
_SOURCES = {
    "qualification_research.json",
    "stage6.json",
    "survey_ranker_profile.json",
    "unsealed/manifest.json",
}

_COMPANION = {"sources.tsv", "missing.txt"}
_COLUMNS = [
    "identifier", "title", "link", "join_kind", "join_key", "supports",
    "local_file", "sha256", "check", "warning", "input_sha256",
]


def _reading_list(source, pins, companions):
    """Every local copy is separately pinned. Links and citations grant no reporting authority."""
    report_digest = pins["donor_report.txt"][1]
    table = "sources.tsv"
    raw = read(source / table, pins[table][1])
    copies = companions - _COMPANION
    listed = set()
    report_found = False
    db_key = f"v6/{DB}"
    try:
        with io.TextIOWrapper(io.BytesIO(raw), encoding="utf-8", newline="") as stream:
            rows = csv.reader(stream, delimiter="\t", strict=True)
            require(next(rows, None) == _COLUMNS, "invalid sources header")
            for row in rows:
                require(len(row) == len(_COLUMNS), "invalid sources row")
                _, _, link, kind, key, _, local, digest, _, _, pin = row
                if kind == "report":
                    require(not report_found and link == "donor_report.txt" and key == pin == report_digest, "sources report mismatch")
                    report_found = True
                elif link.startswith((f"{db_key}#", f"{DB}#")):
                    fragment = link.partition("#")[2]
                    require(db_key in pins and bool(fragment), "missing source catalog")
                elif link == "v6/manifest.json#/e_kernel/install":
                    require("v6/manifest.json" in pins, "missing source manifest")
                elif not link.startswith(("https://", "http://")):
                    require(local != "absent" and link == "../../../" + local, "invalid source link")
                if local == "absent":
                    require(not digest, "absent source has file digest")
                else:
                    source_path(local, digest)
                    require(local in copies and pins[local][1] == digest, "source copy mismatch")
                    listed.add(local)
    except (UnicodeError, csv.Error) as exc:
        raise Refused("invalid sources table") from exc
    require(report_found, "sources missing report")
    require(copies == listed, "unlisted source copy")
    read(source / "missing.txt", pins["missing.txt"][1])


def validate_assets(source, pins, manifest, *, verify=True):
    """When any report or unsigned evidence file is present, bind all of them."""
    names = pins.keys()
    supplied = (names & (_REPORT | _SOURCES)) | {k for k in names if k.startswith("unsealed/")}
    companions = {
        name for name in names
        if name.partition("/")[0].casefold() == "sources" or name.casefold() in _COMPANION
    }
    if not supplied and not companions:
        return
    require(_REPORT <= names, "incomplete report")
    if companions:
        require(_COMPANION <= companions, "incomplete sources")
        for name in companions - _COMPANION:
            source_path(name, pins[name][1])
        # Full verification binds the table to the report and copies before publication.
        # SQL freshness checks rebind the same inventory without reparsing the catalog.
        if verify:
            _reading_list(source, pins, companions)
    digest = pins["agent_index.json"][1]
    index = decode(read(source / "agent_index.json", digest))
    install = manifest["e_kernel"]["install"]
    expected_assays = sorted(manifest["assays"])
    require(
        isinstance(index, dict)
        and index.get("schema") == "genome-engine/agent-index/4"
        and index.get("can_escalate_current_run") is False
        and index.get("assays") == expected_assays
        and all(
            index.get(k) == install[field]
            for k, field in (
                ("journal_sha256", "journal_sha256"),
                ("as_of", "as_of"),
                ("store_sha256", "store_digest"),
                ("k_ref_sha256", "k_ref_digest"),
            )
        ),
        "report generation mismatch",
    )
    files, tables = index.get("files"), index.get("tables")
    require(
        isinstance(files, dict)
        and files.keys() <= _SOURCES
        and isinstance(tables, dict)
        and (not tables or "unsealed/manifest.json" in files),
        "invalid evidence inventory",
    )
    expected = files.copy()
    for name, table in tables.items():
        require(isinstance(table, dict) and "/" not in name, "invalid unsealed table")
        expected[f"unsealed/{name}.parquet"] = table.get("sha256")
    require(supplied == _REPORT | expected.keys(), "report membership mismatch")
    for name, pin in expected.items():
        require(pins[name][1] == hexdigest(pin), "report file mismatch")
    read(source / "donor_report.txt", pins["donor_report.txt"][1])  # Pinned bytes only. The prose is never searched.
    _report_items(read(source / "report_items.json", pins["report_items.json"][1]), expected_assays, digest)


def _report_items(raw, expected_assays, index_digest):
    """The typed items the report was rendered from name its assays and the evidence index it was written beside."""
    items = decode(raw)
    require(raw == encode(items, wire=True), "noncanonical report items")
    paragraphs = items.get("paragraphs") if isinstance(items, dict) else None
    require(
        isinstance(paragraphs, list)
        and items.get("schema_version") == "report-items/v2"
        and all(isinstance(p, dict) and isinstance(p.get("section"), str) and isinstance(p.get("items"), list)
                for p in paragraphs),
        "invalid report items",
    )
    hexdigest(items.get("layout_sha256"))
    require(items.get("assays") == expected_assays, "report items of another assay")
    require(not any(item.get("kind") == "legacy" for item in _nested(paragraphs)), "legacy report items")
    sections = [p for p in paragraphs if p["section"] == "evidence_index"]
    indexes = [item for p in sections for item in p["items"] if isinstance(item, dict) and item.get("kind") == "index"]
    require(len(sections) == 1 and len(indexes) == 1, "report index mismatch")
    (index,) = indexes
    require(
        index.get("status") == "value"
        and index.get("evidence_basis") == "unsigned"
        and index.get("terms") == {"file": "agent_index.json", "sha256": index_digest},
        "report index mismatch",
    )


def _nested(value):
    """Every JSON object inside VALUE, at any depth (iterative)."""
    stack = [value]
    while stack:
        node = stack.pop()
        if isinstance(node, dict):
            yield node
            stack.extend(node.values())
        elif isinstance(node, list):
            stack.extend(node)
