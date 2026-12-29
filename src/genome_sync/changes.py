"""Closed typed `changes.json` sidecar (`donor-changes/v1`) replacing Markdown/TSV scraping."""

from __future__ import annotations

from collections import Counter

from .storage import decode, encode, hexdigest, instant, integer, require

CHANGES_FILE = "changes.json"
CHANGES_SCHEMA_VERSION = "donor-changes/v1"
COMPARED_SCOPES = frozenset({"signed_only", "signed_and_confirmations"})
SIGNED_CHANGE_KINDS = (
    "withheld",
    "replaced",
    "result_changed",
    "gone",
    "dropped",
    "added",
    "guidance",
    "coverage",
    "gap",
    "answered",
)
UNCHANGED_COUNT_KEYS = ("same_answer", "unanswered_in_both")
COUNT_KEYS = ("confirmation", *SIGNED_CHANGE_KINDS, *UNCHANGED_COUNT_KEYS)
ROW_FIELDS = (
    "change",
    "question",
    "rule",
    "gene",
    "before",
    "after",
    "dropped",
    "reason",
    "blocked_by",
)
CONFIRMATION_FIELDS = ("question", "gene", "before", "after", "reason")
SNAPSHOT_FIELDS = ("generation", "plan_sha256", "genome_duckdb_sha256", "published_at")
TOP_FIELDS = (
    "schema_version",
    "donor_id",
    "previous",
    "current",
    "compared",
    "counts",
    "rows",
    "confirmations",
)


def _text(value) -> bool:
    return type(value) is str and bool(value.strip()) and "\0" not in value


def _validate_snapshot(snapshot, label):
    require(isinstance(snapshot, dict) and set(snapshot) == set(SNAPSHOT_FIELDS), f"invalid {label} fields")
    integer(snapshot["generation"], 1)
    hexdigest(snapshot["plan_sha256"])
    hexdigest(snapshot["genome_duckdb_sha256"])
    ts = None
    if snapshot["published_at"] is not None:
        require(_text(snapshot["published_at"]), f"invalid {label}.published_at")
        ts = instant(snapshot["published_at"])
    return snapshot, ts


def _validate_string_list(value, label):
    require(isinstance(value, list) and all(_text(item) for item in value), f"invalid {label}")
    require(value == sorted(set(value)), f"{label} must be sorted and unique")


def _row_sort_key(row):
    return (SIGNED_CHANGE_KINDS.index(row["change"]), row["rule"] == "site_call", row["question"])


def _validate_row(row):
    require(isinstance(row, dict) and set(row) == set(ROW_FIELDS), "invalid change row fields")
    change = row["change"]
    require(type(change) is str and change in SIGNED_CHANGE_KINDS, f"invalid change kind {change!r}")
    require(_text(row["question"]) and _text(row["rule"]), "invalid change row identity")
    require(row["gene"] is None or _text(row["gene"]), "invalid change row gene")
    require(row["before"] is None or type(row["before"]) is dict, "invalid change row before")
    require(row["after"] is None or type(row["after"]) is dict, "invalid change row after")
    require(row["before"] is not None or row["after"] is not None, "empty change row")
    _validate_string_list(row["dropped"], "row.dropped")
    _validate_string_list(row["blocked_by"], "row.blocked_by")
    reason = row["reason"]
    require(reason is None or _text(reason) or type(reason) is dict, "invalid change row reason")


def _validate_confirmation(item):
    require(isinstance(item, dict) and set(item) == set(CONFIRMATION_FIELDS), "invalid confirmation fields")
    require(_text(item["question"]), "invalid confirmation question")
    require(item["gene"] is None or _text(item["gene"]), "invalid confirmation gene")
    require(item["before"] is None or type(item["before"]) is dict, "invalid confirmation before")
    require(item["after"] is None or type(item["after"]) is dict, "invalid confirmation after")
    require(item["before"] is not None or item["after"] is not None, "empty confirmation row")
    reason = item["reason"]
    require(reason is None or _text(reason) or type(reason) is dict, "invalid confirmation reason")


def validate_changes(doc):
    """Validate a `donor-changes/v1` document fail-closed."""
    require(isinstance(doc, dict) and set(doc) == set(TOP_FIELDS), "invalid changes document fields")
    require(doc["schema_version"] == CHANGES_SCHEMA_VERSION, "unsupported changes schema")
    require(_text(doc["donor_id"]), "invalid changes donor_id")
    prev, prev_ts = _validate_snapshot(doc["previous"], "previous")
    curr, curr_ts = _validate_snapshot(doc["current"], "current")
    require(curr["generation"] >= prev["generation"], "generation rollback in changes document")
    if prev_ts is not None and curr_ts is not None:
        require(curr_ts >= prev_ts, "published_at rollback in changes document")
    compared = doc["compared"]
    require(type(compared) is str and compared in COMPARED_SCOPES, "invalid changes compared scope")

    rows = doc["rows"]
    require(type(rows) is list, "invalid changes rows")
    for row in rows:
        _validate_row(row)
    questions = [row["question"] for row in rows]
    require(len(questions) == len(set(questions)), "duplicate question in changes rows")
    require(rows == sorted(rows, key=_row_sort_key), "unsorted changes rows")

    confirmations = doc["confirmations"]
    require(type(confirmations) is list, "invalid changes confirmations")
    for item in confirmations:
        _validate_confirmation(item)
    conf_questions = [item["question"] for item in confirmations]
    require(len(conf_questions) == len(set(conf_questions)), "duplicate question in confirmations")
    require(confirmations == sorted(confirmations, key=lambda item: item["question"]), "unsorted confirmations")
    if compared == "signed_only":
        require(len(confirmations) == 0, "signed_only changes document cannot carry confirmations")

    counts = doc["counts"]
    require(isinstance(counts, dict) and set(counts) == set(COUNT_KEYS), "invalid changes counts")
    for key in COUNT_KEYS:
        integer(counts[key], 0)
    observed = Counter(row["change"] for row in rows)
    for kind in SIGNED_CHANGE_KINDS:
        require(counts[kind] == observed[kind], f"changes count mismatch for {kind}")
    require(counts["confirmation"] == len(confirmations), "changes confirmation count mismatch")
    return doc


def decode_changes(raw: bytes):
    """Decode and strictly verify canonical `changes.json` bytes."""
    require(type(raw) is bytes, "invalid changes bytes")
    doc = validate_changes(decode(raw))
    require(raw == encode(doc, wire=True), "noncanonical changes.json bytes")
    return doc


def matches_interval(
    doc,
    *,
    previous_generation: int,
    previous_db_sha256: str,
    current_generation: int,
    current_db_sha256: str,
    previous_plan_sha256: str | None = None,
    current_plan_sha256: str | None = None,
    require_contiguous: bool = True,
) -> bool:
    """Typed check that `doc` covers the exact interval between two genome.duckdb generations."""
    validate_changes(doc)
    integer(previous_generation, 1)
    integer(current_generation, 1)
    hexdigest(previous_db_sha256)
    hexdigest(current_db_sha256)
    if previous_plan_sha256 is not None:
        hexdigest(previous_plan_sha256)
    if current_plan_sha256 is not None:
        hexdigest(current_plan_sha256)
    if require_contiguous and current_generation != previous_generation + 1:
        return False
    prev, curr = doc["previous"], doc["current"]
    if (
        prev["generation"] != previous_generation
        or prev["genome_duckdb_sha256"] != previous_db_sha256
        or curr["generation"] != current_generation
        or curr["genome_duckdb_sha256"] != current_db_sha256
    ):
        return False
    if previous_plan_sha256 is not None and prev["plan_sha256"] != previous_plan_sha256:
        return False
    return not (current_plan_sha256 is not None and curr["plan_sha256"] != current_plan_sha256)
