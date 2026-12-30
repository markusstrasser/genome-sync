"""Clean-slate local state, external anti-rollback floor, generation activation, and START_HERE.md."""

from __future__ import annotations

import hashlib
import os
import re
import secrets
import shutil
from collections.abc import Callable
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from . import config, wire
from .changes import CHANGES_FILE, decode_changes, matches_interval
from .storage import (
    CONTROL_LOCK,
    CURRENT_FILE,
    DB,
    EVIDENCE_GUIDE,
    GC_LOCK,
    GENERATIONS_DIR,
    GUIDE,
    REPORT,
    RETAINED_DIR,
    STATE_DIR,
    STATE_FILE,
    SURVEY,
    SYNC_LOCK,
    Refused,
    SnapshotStaleWithdrawn,
    advice,
    canonical,
    check,
    decode,
    encode,
    exists,
    hexdigest,
    instant,
    integer,
    load,
    lock,
    matches,
    mkdir,
    prune_empty_parents,
    put,
    read,
    remove,
    remove_tree,
    rename,
    require,
    sha,
    sync_dir,
)

STATE_SCHEMA = "genome-sync-state/v1"
FLOOR_SCHEMA = "genome-sync-floor/v1"
START_HERE_MAX_BYTES = 2048
VALID_STATUSES = frozenset({"ACTIVE", "WAITING", "WITHDRAWN"})
_GEN_PREFIX_RE = re.compile(r"g[1-9][0-9]*-[0-9a-f]{12}")
DOWNLOAD_PREFIX = "download-"
# Folders in `generations/` that only a running sync may own, by their complete generated names:
# `.staging-<prefix>` (sync.py), `.install-<prefix>-<pid>` and `.damaged-<prefix>-<pid>` (below).
_PARTIAL_RE = re.compile(
    rf"\.staging-{_GEN_PREFIX_RE.pattern}|\.(?:install|damaged)-{_GEN_PREFIX_RE.pattern}-[1-9][0-9]*"
)
_LAB_COMMIT = "lab_commit_id"

# Client-only trust root configuration (kept out of pure shared `wire.py`).
# `scripts/build_package.py --pubkeys` puts the pins beside this module; source checkouts have none (fail closed).
OPERATOR_KEYS_ENV = "GENOME_SYNC_OPERATOR_KEYS"
OPERATOR_KEYS_FILE = "operator-keys.json"
_PACKAGED_KEYS = Path(__file__).with_name(OPERATOR_KEYS_FILE)
PINNED_OPERATOR_KEYS: dict[str, str] = decode(read(_PACKAGED_KEYS)) if _PACKAGED_KEYS.is_file() else {}


class CleanupFailed(Refused):
    """Withdrawn or replaced files are still on disk. The state is committed and the next run tries again."""


def _load_enrolled_pubkeys() -> dict[str, str] | None:
    try:
        raw = read(config.folder() / OPERATOR_KEYS_FILE)
    except FileNotFoundError:
        return None
    require(0 < len(raw) <= wire.CONTROL_LIMIT, "invalid operator-keys.json size")
    return _pubkeys(decode(raw))


def _pubkeys(parsed: dict[str, str]) -> dict[str, str]:
    wire.validate_pubkeys(parsed)
    return dict(parsed)


def save_enrolled_pubkeys(pubkeys: dict[str, str]) -> None:
    put((config.folder() / OPERATOR_KEYS_FILE).resolve(), encode(_pubkeys(pubkeys), wire=True))


def resolve_pubkeys(pubkeys: dict[str, str] | None = None) -> dict[str, str]:
    """Return pinned operator pubkeys (explicit > env override > release wheel pins > enrolled file)."""
    if pubkeys is not None:
        return _pubkeys(pubkeys)
    if override := os.environ.get(OPERATOR_KEYS_ENV):
        return _pubkeys(decode(override))
    if PINNED_OPERATOR_KEYS:
        return _pubkeys(PINNED_OPERATOR_KEYS)
    enrolled = _load_enrolled_pubkeys()
    if enrolled is not None:
        return enrolled
    raise Refused(
        "no pinned operator keys configured; pass pubkeys, set GENOME_SYNC_OPERATOR_KEYS, "
        "or enroll with a pinned invitation"
    )


DEFAULT_EVIDENCE_MD = (
    "# Evidence & Schema Reference\n\n"
    "All tables and views live in the flat `main` schema of `generations/<prefix>/genome.duckdb`.\n"
    "Only `evidence_tier = 'signed_claim'` rows (`status = 'value'`, `is_withdrawn = false`) are signed.\n"
    "Set `disabled_optimizers='statistics_propagation,common_subplan'` before querying views directly.\n"
)


def _now_utc() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def state_dir(root: Path) -> Path:
    return root / STATE_DIR


def current_path(root: Path) -> Path:
    return state_dir(root) / CURRENT_FILE


def state_path(root: Path) -> Path:
    return state_dir(root) / STATE_FILE


def _validate_gen_prefix(prefix: object) -> str:
    require(
        type(prefix) is str and _GEN_PREFIX_RE.fullmatch(prefix) is not None,
        f"invalid generation prefix {prefix!r}",
    )
    assert isinstance(prefix, str)
    return prefix


def generation_dir(root: Path, prefix: str) -> Path:
    return root / GENERATIONS_DIR / _validate_gen_prefix(prefix)


def floor_path(donor_id: str) -> Path:
    """External anti-rollback floor outside the synced donor folder (DECISIONS.md:3088)."""
    base = os.environ.get("XDG_STATE_HOME")
    state_root = Path(base) if base else (Path.home() / ".local" / "state")
    require(state_root.is_absolute(), "XDG_STATE_HOME must be an absolute path")
    digest_name = hashlib.sha256(donor_id.encode("utf-8")).hexdigest() + ".json"
    return state_root / "genome-sync" / "floors" / digest_name


def load_floor(donor_id: str) -> dict[str, Any] | None:
    path = floor_path(donor_id)
    if not exists(path):
        return None
    doc = load(path)
    require(
        isinstance(doc, dict)
        and doc.get("schema_version") == FLOOR_SCHEMA
        and doc.get("donor_id") == donor_id,
        "corrupt external anti-rollback floor",
    )
    integer(doc.get("highest_control_seq"), 1)
    hexdigest(doc.get("last_current_sha256"))
    integer(doc.get("minimum_generation"), 0)
    require(type(doc.get("withdrawn_generations")) is list, "corrupt floor withdrawn_generations")
    require(type(doc.get("seen_generations")) is dict, "corrupt floor seen_generations")
    if doc.get("highest_withdrawal_epoch") is not None:
        integer(doc.get("highest_withdrawal_epoch"), 0)
    if doc.get("highest_withdrawal_ledger_sha256") is not None:
        hexdigest(doc.get("highest_withdrawal_ledger_sha256"))
    return doc


def save_floor(
    donor_id: str,
    current: dict[str, Any],
    raw_current: bytes,
    *,
    manifest: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Monotonically advance and fsync the external anti-rollback floor under a per-donor lock."""
    with lock(floor_path(donor_id).with_suffix(".lock")):
        prior = load_floor(donor_id)
        if prior is not None:
            wire.check_current_transition(current, raw_current, floor=prior)
        if manifest is not None:
            wire.check_manifest_withdrawal_floor(manifest, prior)
        seen: dict[str, str] = {}
        if prior is not None:
            for k, v in prior.get("seen_generations", {}).items():
                seen[str(int(k))] = hexdigest(v)
        withdrawn_map: dict[int, str] = {}
        if prior is not None:
            for entry in prior.get("withdrawn_generations", []):
                withdrawn_map[integer(entry["generation"], 0)] = hexdigest(entry["manifest_sha256"])
        for entry in current["withdrawn_generations"]:
            g = entry["generation"]
            h = entry["manifest_sha256"]
            withdrawn_map[g] = h
            seen[str(g)] = h
        if current["active_generation"] is not None:
            seen[str(current["active_generation"])] = current["active_manifest_sha256"]

        highest_epoch = prior.get("highest_withdrawal_epoch") if prior is not None else None
        highest_ledger = prior.get("highest_withdrawal_ledger_sha256") if prior is not None else None
        if manifest is not None:
            m_epoch = manifest["withdrawal_epoch"]
            m_ledger = manifest["applied_ledger_sha256"]
            if highest_epoch is None or m_epoch > highest_epoch:
                highest_epoch = m_epoch
                highest_ledger = m_ledger

        doc: dict[str, Any] = {
            "schema_version": FLOOR_SCHEMA,
            "donor_id": donor_id,
            "highest_control_seq": current["control_seq"],
            "last_current_sha256": sha(raw_current),
            "minimum_generation": max(
                current["minimum_generation"],
                prior["minimum_generation"] if prior is not None else 0,
            ),
            "withdrawn_generations": [
                {"generation": g, "manifest_sha256": h}
                for g, h in sorted(withdrawn_map.items())
            ],
            "seen_generations": dict(sorted(seen.items(), key=lambda kv: int(kv[0]))),
        }
        if highest_epoch is not None:
            doc["highest_withdrawal_epoch"] = highest_epoch
            doc["highest_withdrawal_ledger_sha256"] = highest_ledger
        put(floor_path(donor_id), encode(doc, wire=True), mode=0o600)
        return doc


def control_lock(root: Path):
    """Separate control-acceptance lock (never held across SQL reads or long downloads)."""
    return lock(state_dir(root) / CONTROL_LOCK)


def gc_lock(root: Path):
    """File-reclamation lock, taken before the control lock.

    Waits for another reclamation. Skipping instead could leave a withdrawal that was accepted
    after the other process read the state, and still report success.
    """
    return lock(state_dir(root) / GC_LOCK)


def sync_lock(root: Path):
    """One sync per folder, from sweep through activation."""
    return lock(
        state_dir(root) / SYNC_LOCK,
        blocking=False,
        busy="another genome-sync is already running on this folder",
    )


def _validate_state_paths(doc: dict[str, Any]) -> None:
    active_prefix = doc.get("active_prefix")
    if active_prefix is not None:
        _validate_gen_prefix(active_prefix)
    owned = doc.get("owned_generations", [])
    require(isinstance(owned, list), "corrupt state owned_generations")
    for prefix in owned:
        _validate_gen_prefix(prefix)
    owned_labs = doc.get("owned_labs", {})
    require(isinstance(owned_labs, dict), "corrupt state owned_labs")
    for rel in owned_labs:
        require(canonical(rel, bound=False).startswith("labs/"), f"unsafe state owned_labs path {rel!r}")
    retained_labs = doc.get("retained_labs", {})
    require(isinstance(retained_labs, dict), "corrupt state retained_labs")
    for rel in retained_labs:
        require(
            canonical(rel, bound=False).startswith(f"{RETAINED_DIR}/"),
            f"unsafe state retained_labs path {rel!r}",
        )
    pending = doc.get("pending_lab_cleanup")
    if pending is not None:
        require(isinstance(pending, dict), "corrupt state pending_lab_cleanup")
        retire = pending.get("retire", {})
        require(isinstance(retire, dict) and isinstance(pending.get("prune"), bool), "corrupt pending_lab_cleanup")
        for rel in retire:
            require(canonical(rel, bound=False).startswith("labs/"), f"unsafe pending lab cleanup path {rel!r}")


def load_local_state(root: Path) -> dict[str, Any] | None:
    path = state_path(root)
    if not exists(path):
        return None
    doc = load(path)
    require(
        isinstance(doc, dict)
        and doc.get("schema_version") == STATE_SCHEMA
        and doc.get("status") in VALID_STATUSES,
        "corrupt local state.json",
    )
    _validate_state_paths(doc)
    return doc


def lab_commit(root: Path) -> str | None:
    """The random ID of the last sync that committed lab files. Every other change of `state.json` keeps it.

    A digest of the state cannot replace it: a repair can commit the same state twice in one second.
    """
    path = state_path(root)
    if not exists(path):
        return None
    state = load(path)
    require(isinstance(state, dict), "corrupt local state.json")
    return state.get(_LAB_COMMIT)


def _new_lab_commit() -> str:
    return secrets.token_hex(16)


def _rewrite_state(root: Path, state: dict[str, Any]) -> None:
    """Replace `state.json` without committing lab files, so that `transaction.recover` still decides the same."""
    state[_LAB_COMMIT] = lab_commit(root)
    put(state_path(root), encode(state, wire=True), mode=0o600)


def load_local_current(
    root: Path,
    *,
    pubkeys: dict[str, str] | None = None,
    expected_donor_id: str | None = None,
    allow_untrusted_prior: bool = False,
) -> tuple[bytes, dict[str, Any]] | tuple[None, None]:
    path = current_path(root)
    if not exists(path):
        return None, None
    raw = read(path)
    resolved = resolve_pubkeys(pubkeys)
    try:
        _, payload, _ = wire.verify_current(raw, pubkeys=resolved, expected_donor_id=expected_donor_id)
    except Refused as exc:
        if allow_untrusted_prior and "unknown signing key_id" in str(exc):
            donor_hint = expected_donor_id
            if donor_hint is None:
                st = load_local_state(root)
                donor_hint = st.get("donor_id") if st is not None else None
            if donor_hint is not None and load_floor(donor_hint) is not None:
                return None, None
            raise Refused(
                "local CURRENT.json was signed by a revoked/untrusted key and no external anti-rollback floor exists; "
                "re-sync into a fresh folder"
            ) from None
        raise
    return raw, payload


def check_transition(
    root: Path, raw_current: bytes, current: dict[str, Any], *, pubkeys: dict[str, str]
) -> dict[str, Any] | None:
    """Refuse a rollback of the local CURRENT.json or the external floor. Return the floor."""
    donor_id = current["donor_id"]
    prior_raw, prior_current = load_local_current(
        root, pubkeys=pubkeys, expected_donor_id=donor_id, allow_untrusted_prior=True
    )
    floor = load_floor(donor_id)
    wire.check_current_transition(
        current, raw_current, prior_current=prior_current, prior_raw=prior_raw, floor=floor
    )
    return floor


def _root_copies(state: dict[str, Any] | None) -> tuple[str, ...]:
    """Donor files at the top of the folder that go with a generation. A `survey.md` of the donor's own stays."""
    return (REPORT, SURVEY) if state and state.get("owns_survey") else (REPORT,)


def _unlink_root_copies(root: Path, state: dict[str, Any] | None) -> None:
    for name in _root_copies(state):
        if exists(root / name):
            remove(root / name)


def _chmod_readonly_tree(folder: Path) -> None:
    """Set generation files to 0o444 and directories to 0o555."""
    for dirpath, _, filenames in os.walk(folder, topdown=False):
        for name in filenames:
            os.chmod(Path(dirpath) / name, 0o444)
        os.chmod(dirpath, 0o555)


def _trim_bullet(text: str, limit: int = 160) -> str:
    cleaned = " ".join(text.split())
    return cleaned if len(cleaned) <= limit else cleaned[: limit - 3] + "..."


def render_start_here(
    status: str,
    *,
    donor_id: str,
    generation: int | None = None,
    manifest_prefix: str | None = None,
    assays: list[str] | tuple[str, ...] = (),
    notices: list[dict[str, Any]] | tuple[dict[str, Any], ...] = (),
    withdrawn_generations: list[dict[str, Any]] | tuple[dict[str, Any], ...] = (),
    lab_paths: list[str] | tuple[str, ...] = (),
) -> str:
    """Mechanically render `<2 KB` Prescriptive `START_HERE.md` (WITHDRAWN > WAITING > ACTIVE).

    Never fails on realistic donor metadata: trims/omits optional hints to stay <= 2,048 bytes.
    """
    require(status in VALID_STATUSES, f"invalid guide status {status!r}")

    if status == "WITHDRAWN":
        reasons = [
            f"- Gen {w['generation']}: {_trim_bullet(str(w['reason']))}"
            for w in withdrawn_generations[-3:]
            if isinstance(w, dict) and w.get("reason")
        ]
        if not reasons:
            reasons = [
                f"- {_trim_bullet(str(n['text']))}"
                for n in notices[-3:]
                if isinstance(n, dict) and n.get("severity") == "withdrawn"
            ]
        reason_block = "\n".join(reasons) if reasons else "- A prior release was withdrawn by the operator."
        text = (
            "# Genome Results WITHDRAWN\n\n"
            "**DO NOT CITE prior printouts, reports, or databases from this folder.**\n"
            "`donor_report.txt` has been removed until a verified replacement is installed.\n\n"
            "## Action required\n"
            "Run `genome-sync sync --only results` to fetch the replacement release.\n\n"
            f"## Withdrawal notice\n{reason_block}\n\n"
            f"Schema guide: [{EVIDENCE_GUIDE}]({EVIDENCE_GUIDE})\n"
        )
    elif status == "WAITING":
        notice_lines = [
            f"- [{n['severity']}] {_trim_bullet(str(n['text']))}"
            for n in notices[-3:]
            if isinstance(n, dict) and n.get("text")
        ]
        notice_block = ("\n## Notices\n" + "\n".join(notice_lines) + "\n") if notice_lines else ""
        text = (
            "# Genome Results Pending (WAITING)\n\n"
            "No active verified generation is currently installed in this folder.\n"
            "Do not treat the absence of files as negative genetic findings.\n\n"
            "## Action required\n"
            "Run `genome-sync sync --only results` to download and verify the latest release.\n"
            f"{notice_block}\n"
            f"Schema guide: [{EVIDENCE_GUIDE}]({EVIDENCE_GUIDE})\n"
        )
    else:
        db_rel = f"{GENERATIONS_DIR}/{manifest_prefix}/{DB}" if manifest_prefix else DB
        items_rel = f"{GENERATIONS_DIR}/{manifest_prefix}/report_items.json" if manifest_prefix else "report_items.json"

        def _active_body(assay_hint: str, lab_hint: str, notice_block: str) -> str:
            return (
                "# Genome Folder Guide (GRCh38)\n\n"
                f"Report: `{REPORT}` · Schema: [{EVIDENCE_GUIDE}]({EVIDENCE_GUIDE}) · Items: `{items_rel}`.\n"
                "Precedence: If prose disagrees with a live row's `status`, `is_withdrawn`, `caveat`, or "
                "`trap_warning` in `genome.duckdb`, follow the database row and flag the conflict.\n"
                f"{notice_block}\n"
                f"## 1. Query `{db_rel}` first (flat `main`{assay_hint})\n\n"
                "- **Client (offline — checks local withdrawals + guards; sync first for remote updates):** `genome-sync query .`\n"
                "- **Direct DuckDB/Python (RO; set first or views refuse):** "
                "`SET disabled_optimizers='statistics_propagation,common_subplan';`\n\n"
                "Front-door views (1-based GRCh38 unless `*0`):\n"
                "```sql\n"
                "SELECT * FROM gene_dossier('HFE');\n"
                "SELECT * FROM medication_dossier('clopidogrel');       -- generic\n"
                "SELECT * FROM coverage_at('chr6', 26092913, 26092913); -- gaps too\n"
                "SELECT * FROM findings ORDER BY priority_rank LIMIT 50;\n"
                "SELECT * FROM key_positions WHERE gene = 'CYP2C19';\n"
                "SELECT * FROM unavailable_sources;\n"
                "```\n\n"
                "## 2. Mandatory rules\n\n"
                "1. **Read every row field:** `evidence_tier`, `status`, `reason`, `callable_status`, "
                "`caveat`, `trap_warning`, `assay_agreement`.\n"
                "2. **Tiers:** Only `evidence_tier='signed_claim'`, `status='value'`, `is_withdrawn=false` "
                "is signed. Unsigned rows never override refused or withdrawn claims.\n"
                "3. **Absence != negative:** `refused`, `uncovered`, `withdrawn`, `missing`, `NULL`, or 0 rows "
                "is never an all-clear.\n"
                "4. **Conflicts:** Never pick a winner on `assays_differ`. Assay agreement is not clinical "
                "confirmation; actionable positives need clinical lab confirmation.\n"
                "5. **Scope:** Screens check listed coding/splice targets only (miss >=50 bp SVs, deep introns, "
                "paralogs, unscreened genes). Family history keeps its weight.\n"
                f"6. **Freshness & raw:** Quote freshness warnings. `labs/<assay>/`{lab_hint} "
                "(`samtools`/`bcftools`) is unsigned; `survey.md` is self-reported context.\n"
            )

        def _fmt_notices(limit_count: int, trim_len: int) -> str:
            valid = [n for n in notices if isinstance(n, dict) and n.get("text")]
            if not valid:
                return ""
            # Prioritize warning notices over informational notices so important notices survive trimming.
            ordered = [n for n in valid if n.get("severity") == "warning"] + [
                n for n in valid if n.get("severity") != "warning"
            ]
            if limit_count == 0:
                return f"\n## Notices\n- {len(ordered)} active notice(s) in `.genome-sync/CURRENT.json`\n"
            shown = ordered[:limit_count]
            lines = [f"- [{n['severity']}] {_trim_bullet(str(n['text']), trim_len)}" for n in shown]
            omitted = len(ordered) - len(shown)
            if omitted > 0:
                lines.append(f"- (+{omitted} more in `.genome-sync/CURRENT.json`)")
            return "\n## Notices\n" + "\n".join(lines) + "\n"

        assay_hint = f"; {', '.join(assays[:4])}" if assays else ""
        lab_hint = f" ({', '.join(lab_paths[:2])})" if lab_paths else ""
        candidates = (
            (assay_hint, lab_hint, _fmt_notices(3, 120)),
            (assay_hint, "", _fmt_notices(3, 120)),
            ("", "", _fmt_notices(2, 90)),
            ("", "", _fmt_notices(1, 60)),
            ("", "", _fmt_notices(0, 0)),
            ("", "", ""),
        )
        text = _active_body(*candidates[-1])
        for a_h, l_h, n_b in candidates:
            trial = _active_body(a_h, l_h, n_b)
            if len(trial.encode("utf-8")) <= START_HERE_MAX_BYTES:
                text = trial
                break

    encoded = text.encode("utf-8")
    require(
        len(encoded) <= START_HERE_MAX_BYTES,
        f"START_HERE.md exceeded {START_HERE_MAX_BYTES}-byte budget ({len(encoded)} bytes)",
    )
    return text


def _ensure_evidence_md(root: Path) -> None:
    if not exists(root / EVIDENCE_GUIDE):
        put(root / EVIDENCE_GUIDE, DEFAULT_EVIDENCE_MD.encode("utf-8"), mode=0o644)


def _guide(current: dict[str, Any], state: dict[str, Any]) -> str:
    return render_start_here(
        state["status"],
        donor_id=state["donor_id"],
        generation=state["active_generation"],
        manifest_prefix=state["active_prefix"],
        assays=state["assays"],
        notices=current["notices"],
        withdrawn_generations=current["withdrawn_generations"],
        lab_paths=sorted(state["owned_labs"]),
    )


def _publish_root(root: Path, manifest: dict[str, Any], gen_dir: Path, guide: str) -> None:
    """Copy the committed generation's guides, survey and report to the donor folder. Safe to repeat.

    The report goes last. Activation deletes the old one before it commits `state.json`, so a
    missing report always means that this step has not finished, and an old report never stands
    beside a new state.
    """
    files = {entry["logical_path"]: entry for entry in manifest["files"]}
    if EVIDENCE_GUIDE not in files:
        _ensure_evidence_md(root)
    put(root / GUIDE, guide.encode("utf-8"), mode=0o644)
    for name in (EVIDENCE_GUIDE, SURVEY, REPORT):
        entry = files.get(name)
        if entry is not None and not matches(root / name, entry["sha256"], entry["bytes"]):
            put(root / name, read(gen_dir / name, entry["sha256"]), mode=0o644)


def _effective_status(
    current: dict[str, Any],
    prior_state: dict[str, Any] | None,
) -> tuple[str, dict[str, Any] | None]:
    """Compute (status, unresolved_control) respecting WITHDRAWN > WAITING > ACTIVE (D3/D4).

    Routine upgrades (minimum_generation unchanged, local gen not withdrawn or blocked by a
    notice targeting it) keep the installed generation ACTIVE until the new generation activates.
    """
    active_gen = current["active_generation"]
    active_sha = current["active_manifest_sha256"]
    min_gen = current["minimum_generation"]
    withdrawn_gens = {entry["generation"] for entry in current["withdrawn_generations"]}

    local_gen = prior_state.get("active_generation") if prior_state else None
    local_sha = prior_state.get("active_manifest_sha256") if prior_state else None
    last_gen = prior_state.get("last_active_generation") if prior_state else None
    prior_was_withdrawn = bool(prior_state and prior_state.get("status") == "WITHDRAWN")

    checked_gen = local_gen if local_gen is not None else last_gen
    local_blocked_notice = wire.has_blocking_withdrawn_notice(current, checked_gen)
    local_invalidated = (
        checked_gen is not None
        and (checked_gen in withdrawn_gens or checked_gen < min_gen or local_blocked_notice)
    )

    if active_gen is None:
        if local_invalidated or withdrawn_gens or wire.has_blocking_withdrawn_notice(current, None) or prior_was_withdrawn:
            return "WITHDRAWN", None
        return "WAITING", None

    active_blocked_notice = wire.has_blocking_withdrawn_notice(current, active_gen)
    if local_gen == active_gen and local_sha == active_sha and not local_invalidated and not active_blocked_notice:
        return "ACTIVE", None

    pending = {
        "target_generation": active_gen,
        "target_manifest_sha256": active_sha,
        "target_manifest_prefix": current["manifest_prefix"],
        "control_seq": current["control_seq"],
    }
    if local_invalidated or active_blocked_notice or prior_was_withdrawn:
        return "WITHDRAWN", pending
    if local_gen is None:
        return "WAITING", pending
    # Routine upgrade (D3): installed local_gen is still valid; keep ACTIVE until replacement activates!
    return "ACTIVE", pending


def accept_control(
    root: Path,
    raw_current: bytes,
    *,
    pubkeys: dict[str, str] | None = None,
    expected_donor_id: str | None = None,
    checked_at: str | None = None,
) -> dict[str, Any]:
    """Verify & atomically accept signed `CURRENT.json` under `control.lock` (decoupled from GC).

    Unlinks `donor_report.txt` and our `survey.md` BEFORE committing `WAITING` or `WITHDRAWN`.
    """
    root = root.resolve()
    mkdir(root)
    resolved = resolve_pubkeys(pubkeys)
    _, current, _ = wire.verify_current(
        raw_current, pubkeys=resolved, expected_donor_id=expected_donor_id
    )
    donor_id = current["donor_id"]
    now = checked_at or _now_utc()
    instant(now)

    with control_lock(root):
        check_transition(root, raw_current, current, pubkeys=resolved)
        prior_state = load_local_state(root)
        if prior_state is not None:
            require(prior_state["donor_id"] == donor_id, "local state donor_id mismatch")

        status, unresolved = _effective_status(current, prior_state)

        # 1. Pre-render START_HERE.md BEFORE mutating local state so budget errors can never half-commit.
        last_gen = (
            prior_state["active_generation"]
            if (prior_state and prior_state.get("active_generation") is not None)
            else (prior_state.get("last_active_generation") if prior_state else None)
        )
        last_plan = (
            prior_state["active_plan_sha256"]
            if (prior_state and prior_state.get("active_generation") is not None)
            else (prior_state.get("last_active_plan_sha256") if prior_state else None)
        )
        last_db = (
            prior_state["active_db_sha256"]
            if (prior_state and prior_state.get("active_generation") is not None)
            else (prior_state.get("last_active_db_sha256") if prior_state else None)
        )
        new_state: dict[str, Any] = {
            "schema_version": STATE_SCHEMA,
            "donor_id": donor_id,
            "status": status,
            "control_seq": current["control_seq"],
            "current_sha256": sha(raw_current),
            "active_generation": (
                prior_state["active_generation"] if (status == "ACTIVE" and prior_state) else None
            ),
            "active_manifest_sha256": (
                prior_state["active_manifest_sha256"] if (status == "ACTIVE" and prior_state) else None
            ),
            "active_prefix": (
                prior_state["active_prefix"] if (status == "ACTIVE" and prior_state) else None
            ),
            "active_plan_sha256": (
                prior_state["active_plan_sha256"] if (status == "ACTIVE" and prior_state) else None
            ),
            "active_db_sha256": (
                prior_state["active_db_sha256"] if (status == "ACTIVE" and prior_state) else None
            ),
            "last_active_generation": last_gen,
            "last_active_plan_sha256": last_plan,
            "last_active_db_sha256": last_db,
            "assays": prior_state["assays"] if (status == "ACTIVE" and prior_state) else [],
            "owned_generations": list(prior_state.get("owned_generations", [])) if prior_state else [],
            "owned_labs": dict(prior_state.get("owned_labs", {})) if prior_state else {},
            "retained_labs": dict(prior_state.get("retained_labs", {})) if prior_state else {},
            "owns_survey": bool(prior_state and prior_state.get("owns_survey")),
            "unresolved_control": unresolved,
            "checked_at": now,
        }
        if prior_state and prior_state.get("pending_lab_cleanup") is not None:
            new_state["pending_lab_cleanup"] = prior_state["pending_lab_cleanup"]
        if status != "ACTIVE" and prior_state and prior_state.get("pending_survey_sha256"):
            new_state["pending_survey_sha256"] = list(prior_state["pending_survey_sha256"])
        guide_text = _guide(current, new_state)

        # 2. Advance external anti-rollback floor FIRST so a crash can never lose floor progress.
        save_floor(donor_id, current, raw_current)

        # 3. Unlink donor_report.txt BEFORE committing WAITING/WITHDRAWN! A failure must not stop the
        # commit. `reclaim_generations` below tries again and reports it.
        if status != "ACTIVE":
            with suppress(OSError):
                _unlink_root_copies(root, prior_state)

        # 4. Persist verbatim CURRENT.json, local state.json, EVIDENCE.md, and START_HERE.md.
        put(current_path(root), raw_current, mode=0o600)
        _rewrite_state(root, new_state)
        guide_error: OSError | None = None
        try:
            _ensure_evidence_md(root)
            put(root / GUIDE, guide_text.encode("utf-8"), mode=0o644)
        except OSError as exc:  # A read-only donor folder must not keep withdrawn results. Raised below.
            guide_error = exc

    # At-rest withdrawal deletion (Decision #2): immediately delete withdrawn generations/g<N>-<sha>/
    # outside control_lock under gc_lock so direct DuckDB cannot read withdrawn rows.
    try:
        if status == "WITHDRAWN" or (status != "ACTIVE" and (exists(root / REPORT) or exists(root / SURVEY))):
            reclaim_generations(root)
            new_state = load_local_state(root) or new_state
    finally:
        if guide_error is not None:
            raise guide_error
    return new_state


def _verify_staged_generation_files(
    staged_dir: Path,
    manifest: dict[str, Any],
    *,
    prior_state: dict[str, Any] | None,
    current: dict[str, Any] | None = None,
) -> str:
    """Verify every file listed in manifest['files'] inside staged_dir; return the database SHA-256."""
    expected_logical = {entry["logical_path"]: entry for entry in manifest["files"]}
    members = [path for path in staged_dir.rglob("*") if path.is_symlink() or not path.is_dir()]
    require(all(path.is_file() and not path.is_symlink() for path in members), "unsafe file in staged generation")
    actual_members = {path.relative_to(staged_dir).as_posix() for path in members} - {"manifest.json"}
    require(actual_members == set(expected_logical), "staged generation file set mismatch")
    for rel, entry in sorted(expected_logical.items()):
        check(staged_dir / rel, entry["sha256"], entry["bytes"])

    # Verify report_items.json (report-items/v2, zero legacy).
    wire.verify_report_items(
        read(staged_dir / "report_items.json", expected_logical["report_items.json"]["sha256"]),
        expected_assays=[a["assay_id"] for a in manifest["assays"]],
        expected_layout_sha256=manifest["report_layout_sha256"],
    )

    db_sha = expected_logical[DB]["sha256"]

    # Verify changes.json if present (and bind interval when upgrading from an unwithdrawn prior gen).
    if manifest["changes_sha256"] is not None:
        changes_doc = decode_changes(
            read(staged_dir / CHANGES_FILE, manifest["changes_sha256"])
        )
        require(changes_doc["donor_id"] == manifest["donor_id"], "changes.json donor_id mismatch")
        require(
            changes_doc["current"]["generation"] == manifest["generation"]
            and changes_doc["current"]["plan_sha256"] == manifest["plan_sha256"]
            and changes_doc["current"]["genome_duckdb_sha256"] == db_sha,
            "changes.json current snapshot mismatch",
        )
        prev_gen = None
        prev_plan = None
        prev_db = None
        if prior_state is not None:
            if prior_state.get("active_generation") is not None:
                prev_gen = prior_state["active_generation"]
                prev_plan = prior_state["active_plan_sha256"]
                prev_db = prior_state["active_db_sha256"]
            elif prior_state.get("last_active_generation") is not None:
                prev_gen = prior_state["last_active_generation"]
                prev_plan = prior_state["last_active_plan_sha256"]
                prev_db = prior_state["last_active_db_sha256"]
        withdrawn_gens = (
            {entry["generation"] for entry in current["withdrawn_generations"]}
            if current is not None
            else set()
        )
        min_gen = current["minimum_generation"] if current is not None else 0
        if (
            prev_gen is not None
            and prev_plan is not None
            and prev_db is not None
            and prev_gen < manifest["generation"]
        ):
            prev_was_withdrawn = (
                prev_gen in withdrawn_gens
                or prev_gen < min_gen
                or (current is not None and wire.has_blocking_withdrawn_notice(current, prev_gen))
            )
            doc_prev_gen = changes_doc["previous"]["generation"]
            if doc_prev_gen == prev_gen or (prev_gen + 1 == manifest["generation"] and not prev_was_withdrawn):
                require(
                    matches_interval(
                        changes_doc,
                        previous_generation=prev_gen,
                        previous_plan_sha256=prev_plan,
                        previous_db_sha256=prev_db,
                        current_generation=manifest["generation"],
                        current_plan_sha256=manifest["plan_sha256"],
                        current_db_sha256=db_sha,
                        require_contiguous=(prev_gen + 1 == manifest["generation"]),
                    ),
                    "changes.json interval mismatch against prior generation",
                )

    return db_sha


def is_generation_intact(
    root: Path,
    prefix: str,
    manifest: dict[str, Any],
    expected_manifest_sha256: str,
) -> bool:
    """Return True iff every pinned file of `generations/<prefix>` verifies."""
    gen_dir = generation_dir(root, prefix)
    try:
        check(gen_dir / "manifest.json", expected_manifest_sha256)
    except (OSError, Refused):
        return False
    return all(matches(gen_dir / e["logical_path"], e["sha256"], e["bytes"]) for e in manifest["files"])


def retained_slot(root: Path, rel: str, observed_sha: str, existing: dict[str, dict[str, Any]]) -> str:
    """Choose a non-colliding `_retained/` path so repeated remove/re-add/remove never overwrites earlier bytes."""
    base = f"{RETAINED_DIR}/{rel}"
    if base not in existing and not exists(root / base):
        return base
    prev = existing.get(base)
    if prev is not None and prev.get("observed_sha256") == observed_sha:
        return base
    return f"{base}.{observed_sha[:8]}"


def lab_records(manifest: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Every original read file of a release and its index, by local path."""
    records: dict[str, dict[str, Any]] = {}
    for entry in manifest["labs"]:
        for part in ("", "index_"):
            if entry[f"{part}local_path"] is not None:
                records[entry[f"{part}local_path"]] = {
                    "assay_id": entry["assay_id"],
                    "remote_path": entry[f"{part}remote_path"],
                    "sha256": entry[f"{part}sha256"],
                    "bytes": entry[f"{part}bytes"],
                }
    return records


def _plan_lab_records(
    root: Path,
    manifest: dict[str, Any],
    prior_state: dict[str, Any] | None,
    *,
    labs_synced: bool,
    prune_labs: bool,
    extra_retained: dict[str, dict[str, Any]] | None = None,
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]], dict[str, Any] | None]:
    """Verify desired labs WITHOUT destructively moving/deleting retired labs before state commit."""
    prior_owned = dict(prior_state.get("owned_labs", {})) if prior_state else {}
    prior_retained = dict(prior_state.get("retained_labs", {})) if prior_state else {}
    prior_pending = prior_state.get("pending_lab_cleanup") if prior_state else None
    if not labs_synced:
        return prior_owned, prior_retained, prior_pending

    desired = lab_records(manifest)
    for rel, rec in sorted(desired.items()):
        check(root / rel, rec["sha256"], rec["bytes"])

    new_retained = dict(prior_retained)
    if extra_retained:
        new_retained.update(extra_retained)

    retire_map: dict[str, dict[str, Any]] = {}
    if isinstance(prior_pending, dict):
        for rel, rec in prior_pending.get("retire", {}).items():
            if rel not in desired:
                retire_map[rel] = rec
    for rel, rec in sorted(prior_owned.items()):
        if rel not in desired and exists(root / rel):
            retire_map[rel] = rec

    pending: dict[str, Any] | None = None
    if retire_map or (prune_labs and new_retained):
        pending = {"retire": retire_map, "prune": bool(prune_labs)}
    return desired, new_retained, pending


def _apply_pending_lab_cleanup(root: Path) -> None:
    """Execute post-commit lab retirement/pruning recorded in `state.json` (crash-idempotent, zero-copy move)."""
    with control_lock(root):
        state = load_local_state(root)
        if state is None:
            return
        pending = state.get("pending_lab_cleanup")
        if not pending:
            return
        prune_labs = bool(pending["prune"])
        retire_map = dict(pending.get("retire", {}))
        owned_labs = state.get("owned_labs", {})
        new_retained = dict(state.get("retained_labs", {}))

        def _checkpoint_state() -> None:
            state["retained_labs"] = new_retained
            state["pending_lab_cleanup"] = (
                {"retire": retire_map, "prune": prune_labs}
                if (retire_map or (prune_labs and new_retained))
                else None
            )
            _rewrite_state(root, state)

        for rel in sorted(retire_map):
            rec = retire_map[rel]
            if rel in owned_labs:
                retire_map.pop(rel, None)
                continue
            live_path = root / rel
            if not exists(live_path):
                retire_map.pop(rel, None)
                continue
            if prune_labs:
                remove(live_path, prune_to=root)
            else:
                with live_path.open("rb") as src:
                    observed_sha = hashlib.file_digest(src, "sha256").hexdigest()
                    observed_size = os.fstat(src.fileno()).st_size
                damaged = observed_sha != rec["sha256"]
                retained_rel = retained_slot(root, rel, observed_sha, new_retained)
                retained_path = root / retained_rel
                rename(live_path, retained_path)
                os.chmod(retained_path, 0o400)
                prune_empty_parents(live_path, root)
                new_retained[retained_rel] = {
                    "original_path": rel,
                    "expected_sha256": rec["sha256"],
                    "observed_sha256": observed_sha,
                    "bytes": observed_size,
                    "damaged": damaged,
                }
            retire_map.pop(rel, None)
            _checkpoint_state()

        if prune_labs:
            for retained_rel in sorted(new_retained):
                retained_path = root / retained_rel
                if exists(retained_path):
                    remove(retained_path, prune_to=root)
                new_retained.pop(retained_rel, None)
                _checkpoint_state()

        if state.get("pending_lab_cleanup") is not None:
            state["retained_labs"] = new_retained
            state["pending_lab_cleanup"] = None
            _rewrite_state(root, state)


def record_labs(
    root: Path,
    manifest: dict[str, Any],
    *,
    prune_labs: bool,
    extra_retained: dict[str, dict[str, Any]],
) -> None:
    """Commit a lab-only sync. The installed results generation stays as it is."""
    with control_lock(root):
        state = load_local_state(root)
        require(state is not None, "missing .genome-sync/state.json")
        assert state is not None
        state["owned_labs"], state["retained_labs"], state["pending_lab_cleanup"] = _plan_lab_records(
            root, manifest, state, labs_synced=True, prune_labs=prune_labs, extra_retained=extra_retained
        )
        state[_LAB_COMMIT] = _new_lab_commit()
        put(state_path(root), encode(state, wire=True), mode=0o600)
    _apply_pending_lab_cleanup(root)


def activate_generation(
    root: Path,
    raw_current: bytes,
    raw_manifest: bytes,
    staged_gen_dir: Path,
    *,
    pubkeys: dict[str, str] | None = None,
    expected_donor_id: str | None = None,
    labs_synced: bool = False,
    prune_labs: bool = False,
    extra_retained: dict[str, dict[str, Any]] | None = None,
    checked_at: str | None = None,
) -> dict[str, Any]:
    """Verify signed manifest + DB + files, install immutable generation, and reclaim old gen."""
    from .query import _connect_readonly, _connect_scratch

    root = root.resolve()
    mkdir(root)
    resolved = resolve_pubkeys(pubkeys)
    _, current, _ = wire.verify_current(
        raw_current, pubkeys=resolved, expected_donor_id=expected_donor_id
    )
    donor_id = current["donor_id"]
    require(
        current["active_generation"] is not None,
        "CURRENT.json has no active generation to activate",
    )
    active_gen = current["active_generation"]
    require(
        not wire.has_blocking_withdrawn_notice(current, active_gen),
        "CURRENT.json carries a withdrawal notice blocking this generation; cannot activate",
    )
    active_sha = current["active_manifest_sha256"]
    prefix = current["manifest_prefix"]

    _, manifest, _ = wire.verify_manifest(
        raw_manifest,
        pubkeys=resolved,
        expected_donor_id=donor_id,
        expected_generation=active_gen,
        expected_manifest_sha256=active_sha,
    )
    now = checked_at or _now_utc()
    instant(now)

    with control_lock(root):
        floor = check_transition(root, raw_current, current, pubkeys=resolved)
        wire.check_manifest_withdrawal_floor(manifest, floor)
        prior_state = load_local_state(root)
        if prior_state is not None:
            require(prior_state["donor_id"] == donor_id, "local state donor_id mismatch")

        db_sha = _verify_staged_generation_files(
            staged_gen_dir, manifest, prior_state=prior_state, current=current
        )

        # Verify signed tables, signed views (D12 scratch fallback), _guard CTEs, and flat main schema BEFORE activation!
        with _connect_readonly(staged_gen_dir / DB) as db, _connect_scratch() as scratch:
            wire.verify_signed_database(manifest, db, scratch_db=scratch)

        gens_root = root / GENERATIONS_DIR
        mkdir(gens_root)
        target_dir = generation_dir(root, prefix)

        def _install_from_staged() -> None:
            put(staged_gen_dir / "manifest.json", raw_manifest, mode=0o600)
            if staged_gen_dir.resolve().parent == gens_root.resolve():
                os.replace(staged_gen_dir, target_dir)
            else:
                staging_local = gens_root / f".install-{prefix}-{os.getpid()}"
                if staging_local.exists():
                    remove_tree(staging_local)
                shutil.copytree(staged_gen_dir, staging_local, symlinks=False)
                os.replace(staging_local, target_dir)
                remove_tree(staged_gen_dir)
            _chmod_readonly_tree(target_dir)
            sync_dir(gens_root)

        owned_labs, retained_labs, pending_cleanup = _plan_lab_records(
            root,
            manifest,
            prior_state,
            labs_synced=labs_synced,
            prune_labs=prune_labs,
            extra_retained=extra_retained,
        )

        if exists(target_dir):
            if staged_gen_dir.resolve() == target_dir.resolve():
                # Already-installed immutable (0o555) generation: verify manifest in place, do not write.
                check(target_dir / "manifest.json", active_sha)
            elif is_generation_intact(root, prefix, manifest, active_sha):
                remove_tree(staged_gen_dir)
            else:
                # Repair damaged/incomplete active generation directory atomically.
                damaged_backup = gens_root / f".damaged-{prefix}-{os.getpid()}"
                if damaged_backup.exists():
                    remove_tree(damaged_backup)
                os.replace(target_dir, damaged_backup)
                try:
                    _install_from_staged()
                except BaseException:
                    if not target_dir.exists() and damaged_backup.exists():
                        os.replace(damaged_backup, target_dir)
                    raise
                remove_tree(damaged_backup)
        else:
            _install_from_staged()

        owned_gens = list(prior_state.get("owned_generations", [])) if prior_state else []
        if prefix not in owned_gens:
            owned_gens.append(prefix)

        assays = [a["assay_id"] for a in manifest["assays"]]
        new_state: dict[str, Any] = {
            "schema_version": STATE_SCHEMA,
            "donor_id": donor_id,
            "status": "ACTIVE",
            "control_seq": current["control_seq"],
            "current_sha256": sha(raw_current),
            "active_generation": active_gen,
            "active_manifest_sha256": active_sha,
            "active_prefix": prefix,
            "active_plan_sha256": manifest["plan_sha256"],
            "active_db_sha256": db_sha,
            "last_active_generation": active_gen,
            "last_active_plan_sha256": manifest["plan_sha256"],
            "last_active_db_sha256": db_sha,
            "assays": assays,
            "owned_generations": owned_gens,
            "owned_labs": owned_labs,
            "retained_labs": retained_labs,
            "pending_lab_cleanup": pending_cleanup,
            "owns_survey": any(entry["logical_path"] == SURVEY for entry in manifest["files"]),
            _LAB_COMMIT: _new_lab_commit() if labs_synced else lab_commit(root),
            "unresolved_control": None,
            "checked_at": now,
        }
        guide_text = _guide(current, new_state)  # A budget error must come before the commit.

        # Commit external floor -> CURRENT.json -> state.json, then refresh the donor's root files.
        save_floor(donor_id, current, raw_current, manifest=manifest)
        survey_entry = next((e for e in manifest["files"] if e["logical_path"] == SURVEY), None)
        if (
            survey_entry is not None
            and exists(root / SURVEY)
            and not (prior_state and prior_state.get("owns_survey"))
            and not matches(root / SURVEY, survey_entry["sha256"], survey_entry["bytes"])
        ):
            # Preserve a donor-authored survey.md under _retained/ rather than overwriting it silently.
            donor_survey = read(root / SURVEY)
            backup_rel = retained_slot(root, SURVEY, sha(donor_survey), {})
            put(root / backup_rel, donor_survey, mode=0o644)
        if prior_state is None or prior_state["active_manifest_sha256"] != active_sha:
            _unlink_root_copies(root, prior_state)
        put(current_path(root), raw_current, mode=0o600)
        put(state_path(root), encode(new_state, wire=True), mode=0o600)
        _publish_root(root, manifest, target_dir, guide_text)

    reclaim_generations(root, prune_retained=labs_synced and prune_labs)
    return load_local_state(root) or new_state


def reclaim_generations(
    root: Path,
    *,
    prune_retained: bool = False,
    partials: bool = False,
    keep: Path | None = None,
    resume: str | None = None,
) -> list[str]:
    """Retain only the single active generation under fixed lock order `gc.lock -> control.lock`.

    Lists real `generations/g<N>-<sha12>` directories (closing crash leaks between os.replace and
    state.json commit) and strictly validates every prefix before removal. Tries every file, then
    lab cleanup, and raises CleanupFailed if anything is left.

    `partials` also deletes what an interrupted sync left: staged results, which can be withdrawn by
    now, and partial downloads, except `keep` and the staged results of the release prefix `resume`.
    Only a caller that holds the sync lock may ask for it.

    A folder that genome-sync never used stays untouched.
    """
    root = root.resolve()
    if not exists(state_dir(root)):  # Taking a lock would create it.
        return []
    removed: list[str] = []
    failures: list[tuple[str, OSError]] = []

    def delete(rel: str, action: Callable[[Path], None]) -> bool:
        try:
            if not exists(root / rel):
                return False
            action(root / rel)
        except OSError as exc:
            failures.append((rel, exc))
            return False
        return True

    def names(rel: str) -> list[str]:
        try:
            return sorted(os.listdir(root / rel))
        except FileNotFoundError:
            return []
        except OSError as exc:
            failures.append((rel, exc))
            return []

    def left(rel: str) -> bool:
        """An entry that cannot be read is still there."""
        try:
            return exists(root / rel)
        except OSError:
            return True

    def finish() -> list[str]:
        if failures:
            listed = ", ".join(rel for rel, _ in failures)
            hint = next(filter(None, (advice(exc) for _, exc in failures)), "")
            raise CleanupFailed(
                f"withdrawn or replaced files could not be deleted from {root}: {listed} ({failures[0][1]}). "
                f"Do not use them.{hint} The next genome-sync or genome-sync local gc tries again"
            )
        return removed

    with gc_lock(root), control_lock(root):
        state = load_local_state(root)
        installed = names(GENERATIONS_DIR)
        for name in names("."):
            if name.startswith(".genome-temp-"):
                delete(name, remove)
        if partials:
            for name in installed:
                if name == f".staging-{resume}":
                    continue
                if _PARTIAL_RE.fullmatch(name) and delete(f"{GENERATIONS_DIR}/{name}", remove_tree):
                    removed.append(name)
            for name in names(STATE_DIR):
                if name.startswith(DOWNLOAD_PREFIX) and (keep is None or name != keep.name):
                    delete(f"{STATE_DIR}/{name}", remove_tree)
        if state is None:
            return finish()
        active = state["status"] == "ACTIVE"
        keep_prefix = state.get("active_prefix") if active else None
        owned = [_validate_gen_prefix(p) for p in state.get("owned_generations", [])]
        candidates = {*owned, *filter(_GEN_PREFIX_RE.fullmatch, installed)}
        matched_delivered_survey = False
        pending_survey_hashes: list[str] = list(state.get("pending_survey_sha256") or ())
        unread_survey_prefixes: set[str] = set()
        if not active:
            for name in _root_copies(state):
                delete(name, remove)
            # If state.json was lost (owns_survey defaulted False), still remove a root survey.md that matches a
            # withdrawn generation's delivered survey without touching a donor-authored survey.
            if not state.get("owns_survey") and left(SURVEY):
                expected_hashes = set(pending_survey_hashes)
                for prefix in sorted(candidates - {keep_prefix}):
                    gen_survey = root / GENERATIONS_DIR / prefix / SURVEY
                    try:
                        if exists(gen_survey):
                            expected_hashes.add(sha(read(gen_survey)))
                    except OSError as exc:
                        failures.append((f"{GENERATIONS_DIR}/{prefix}/{SURVEY}", exc))
                        unread_survey_prefixes.add(prefix)
                if expected_hashes:
                    try:
                        root_survey_sha = sha(read(root / SURVEY))
                    except OSError as exc:
                        failures.append((SURVEY, exc))
                        pending_survey_hashes = sorted(expected_hashes)
                    else:
                        pending_survey_hashes = []
                        if root_survey_sha in expected_hashes:
                            matched_delivered_survey = True
                            delete(SURVEY, remove)
            else:
                pending_survey_hashes = []
        else:
            pending_survey_hashes = []
        for prefix in sorted(candidates - {keep_prefix}):
            # Delete all withdrawn genomic results immediately; if survey.md could not be read and
            # root/survey.md is still present, keep only survey.md itself as ownership proof until settled.
            if prefix in unread_survey_prefixes and left(SURVEY):
                gen_dir = root / GENERATIONS_DIR / prefix
                if gen_dir.is_dir() and not gen_dir.is_symlink():
                    with suppress(OSError):
                        os.chmod(gen_dir, 0o700)
                    for entry in sorted(gen_dir.iterdir()):
                        if entry.name == SURVEY:
                            continue
                        rel = f"{GENERATIONS_DIR}/{prefix}/{entry.name}"
                        delete(rel, remove_tree if entry.is_dir() and not entry.is_symlink() else remove)
                continue
            if delete(f"{GENERATIONS_DIR}/{prefix}", remove_tree):
                removed.append(prefix)

        updated_owned = [p for p in owned if p == keep_prefix or left(f"{GENERATIONS_DIR}/{p}")]
        retained = dict(state.get("retained_labs", {}))
        if prune_retained:
            for rel in sorted(retained):
                delete(rel, lambda path: remove(path, prune_to=root))
            retained = {rel: record for rel, record in retained.items() if left(rel)}
        owns_survey = (bool(state.get("owns_survey")) or matched_delivered_survey) and (active or left(SURVEY))
        pending_value = pending_survey_hashes if (not active and left(SURVEY)) else []
        updates = {
            "owned_generations": updated_owned,
            "retained_labs": retained,
            "owns_survey": owns_survey,
        }
        if any(state.get(name) != value for name, value in updates.items()) or (
            list(state.get("pending_survey_sha256") or ()) != pending_value
        ):
            state.update(updates)
            if pending_value:
                state["pending_survey_sha256"] = pending_value
            else:
                state.pop("pending_survey_sha256", None)
            _rewrite_state(root, state)
    try:
        _apply_pending_lab_cleanup(root)
    except OSError as exc:
        if not failures:
            raise
        failures.append(("original reads", exc))
    return finish()


def _check_control_and_manifest(
    root: Path,
    *,
    pubkeys: dict[str, str] | None = None,
    expected_donor_id: str | None = None,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any], Path, dict[str, dict[str, Any]], bool]:
    """Lightweight O(1) currency, external anti-rollback floor, state, and manifest signature verification (D11)."""
    resolved = resolve_pubkeys(pubkeys)
    raw_current, current = load_local_current(
        root, pubkeys=resolved, expected_donor_id=expected_donor_id
    )
    require(raw_current is not None and current is not None, "folder is not initialized (.genome-sync/CURRENT.json missing)")
    assert raw_current is not None and current is not None
    donor_id = current["donor_id"]

    # Check external anti-rollback floor (detects Time Machine folder restores!).
    floor = load_floor(donor_id)
    if floor is not None:
        wire.check_current_transition(current, raw_current, floor=floor)

    state = load_local_state(root)
    require(state is not None, "missing .genome-sync/state.json")
    assert state is not None
    require(
        state["donor_id"] == donor_id
        and state["control_seq"] == current["control_seq"]
        and state["current_sha256"] == sha(raw_current),
        "local state.json does not match CURRENT.json",
    )
    if state["status"] == "WITHDRAWN":
        for name in _root_copies(state):
            require(not exists(root / name), f"withdrawn folder still contains {name}")
        raise SnapshotStaleWithdrawn("results are withdrawn; run genome-sync sync --only results")
    if state["status"] != "ACTIVE":
        raise Refused("results update pending (WAITING); run genome-sync sync --only results")

    local_gen = state["active_generation"]
    local_sha = state["active_manifest_sha256"]
    local_prefix = state["active_prefix"]
    require(
        local_gen is not None and local_sha is not None and local_prefix is not None,
        "incomplete active generation metadata in state.json",
    )
    withdrawn_gens = {e["generation"] for e in current["withdrawn_generations"]}
    if (
        local_gen in withdrawn_gens
        or local_gen < current["minimum_generation"]
        or wire.has_blocking_withdrawn_notice(current, local_gen)
    ):
        raise SnapshotStaleWithdrawn("installed generation is withdrawn; run genome-sync sync --only results")

    update_available = False
    if (
        current["active_generation"] == local_gen
        and current["active_manifest_sha256"] == local_sha
        and current["manifest_prefix"] == local_prefix
    ):
        require(state.get("unresolved_control") is None, "results update pending; run genome-sync sync --only results")
    else:
        # Routine upgrade (D3): installed local_gen remains valid while newer remote generation is pending.
        require(
            current["active_generation"] is not None
            and local_gen < current["active_generation"]
            and state.get("unresolved_control") is not None,
            "active generation mismatch against CURRENT.json",
        )
        update_available = True

    gen_dir = generation_dir(root, local_prefix)
    require(gen_dir.is_dir(), "active generation directory missing")
    raw_manifest = read(gen_dir / "manifest.json", local_sha)
    _, manifest, _ = wire.verify_manifest(
        raw_manifest,
        pubkeys=resolved,
        expected_donor_id=donor_id,
        expected_generation=local_gen,
        expected_manifest_sha256=local_sha,
    )
    if floor is not None:
        wire.check_manifest_withdrawal_floor(manifest, floor)

    files_by_logical = {entry["logical_path"]: entry for entry in manifest["files"]}
    if not exists(root / REPORT):  # An activation was interrupted after it deleted the old report.
        with control_lock(root):
            if load_local_state(root) == state:
                _publish_root(root, manifest, gen_dir, _guide(current, state))
    return current, state, manifest, gen_dir, files_by_logical, update_available


def check_currency(
    root: Path,
    *,
    pubkeys: dict[str, str] | None = None,
    expected_donor_id: str | None = None,
) -> dict[str, Any]:
    """Fast O(1) currency/floor/manifest verification for default `query` (ZERO whole-file hashing, D11)."""
    root = root.resolve()
    current, state, manifest, gen_dir, files_by_logical, update_available = _check_control_and_manifest(
        root, pubkeys=pubkeys, expected_donor_id=expected_donor_id
    )
    db_path = gen_dir / DB
    for path, name in ((db_path, DB), (root / REPORT, REPORT)):
        require(
            path.is_file() and path.stat().st_size == files_by_logical[name]["bytes"],
            f"{name} missing or size mismatch",
        )
    return {
        "donor_id": current["donor_id"],
        "status": state["status"],
        "control_seq": current["control_seq"],
        "generation": state["active_generation"],
        "manifest_sha256": state["active_manifest_sha256"],
        "active_prefix": state["active_prefix"],
        "plan_sha256": manifest["plan_sha256"],
        "db_sha256": files_by_logical[DB]["sha256"],
        "assays": [a["assay_id"] for a in manifest["assays"]],
        "notices": current["notices"],
        "checked_at": state["checked_at"],
        "db_path": str(db_path),
        "update_available": update_available,
        "manifest": manifest,
    }


def verify_local(
    root: Path,
    *,
    pubkeys: dict[str, str] | None = None,
    expected_donor_id: str | None = None,
    verify_db: bool = True,
) -> dict[str, Any]:
    """Fail-closed full offline verification of CURRENT.json, external floor, file SHA-256s, and DB."""
    from .query import _connect_readonly, _connect_scratch

    root = root.resolve()
    current, state, manifest, gen_dir, files_by_logical, update_available = _check_control_and_manifest(
        root, pubkeys=pubkeys, expected_donor_id=expected_donor_id
    )
    donor_id = current["donor_id"]

    # Verify every file in the active generation and its copies at the top of the folder.
    for rel, entry in sorted(files_by_logical.items()):
        check(gen_dir / rel, entry["sha256"], entry["bytes"])
    for name in (EVIDENCE_GUIDE, SURVEY, REPORT):
        if name in files_by_logical:
            check(root / name, files_by_logical[name]["sha256"], files_by_logical[name]["bytes"])

    # Verify report_items.json & optional changes.json.
    wire.verify_report_items(
        read(gen_dir / "report_items.json", files_by_logical["report_items.json"]["sha256"]),
        expected_assays=[a["assay_id"] for a in manifest["assays"]],
        expected_layout_sha256=manifest["report_layout_sha256"],
    )
    if manifest["changes_sha256"] is not None:
        changes_doc = decode_changes(read(gen_dir / CHANGES_FILE, manifest["changes_sha256"]))
        require(changes_doc["donor_id"] == donor_id, "changes.json donor_id mismatch")

    signed_tables: frozenset[str] = frozenset()
    signed_views: frozenset[str] = frozenset()
    if verify_db:
        with _connect_readonly(gen_dir / DB) as db, _connect_scratch() as scratch:
            signed_tables, signed_views = wire.verify_signed_database(manifest, db, scratch_db=scratch)

    return {
        "donor_id": donor_id,
        "status": state["status"],
        "control_seq": current["control_seq"],
        "generation": state["active_generation"],
        "manifest_sha256": state["active_manifest_sha256"],
        "active_prefix": state["active_prefix"],
        "plan_sha256": manifest["plan_sha256"],
        "db_sha256": files_by_logical[DB]["sha256"],
        "assays": [a["assay_id"] for a in manifest["assays"]],
        "signed_tables": sorted(signed_tables),
        "signed_views": sorted(signed_views),
        "notices": current["notices"],
        "checked_at": state["checked_at"],
        "db_path": str(gen_dir / DB),
        "update_available": update_available,
    }
