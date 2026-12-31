"""Local state, external anti-rollback floor, activation, original reads and START_HERE.md."""

from __future__ import annotations

import hashlib
import os
import re
import stat
from collections.abc import Callable, Collection
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from . import config, wire
from .changes import CHANGES_FILE, decode_changes, snapshot
from .storage import (
    CONTROL_LOCK,
    CURRENT_FILE,
    DB,
    EVIDENCE_GUIDE,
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
    check,
    copy,
    decode,
    encode,
    exists,
    hexdigest,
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
VALID_STATUSES = frozenset({"ACTIVE", "WAITING", "WITHDRAWN"})
_GEN_PREFIX_RE = re.compile(r"g[1-9][0-9]*-[0-9a-f]{12}")
DOWNLOAD_PREFIX = "download-"
# Results that a sync has staged, by their complete generated name. Only a running sync may own them.
# Clients before 2026-12-30 also made `.install-<prefix>-<pid>` and, during a repair, `.damaged-<prefix>-<pid>`.
_PARTIAL_RE = re.compile(
    rf"\.staging-{_GEN_PREFIX_RE.pattern}|\.(?:install|damaged)-{_GEN_PREFIX_RE.pattern}-[1-9][0-9]*"
)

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


def check_activation_pubkeys(pubkeys: dict[str, str]) -> dict[str, str]:
    """Validate invitation pubkeys and fail closed if packaged PINNED_OPERATOR_KEYS disagrees."""
    checked = _pubkeys(pubkeys)
    if PINNED_OPERATOR_KEYS:
        pinned = _pubkeys(PINNED_OPERATOR_KEYS)
        require(
            checked.items() <= pinned.items(),
            "invitation operator keys do not match this release package's pinned operator keys",
        )
    return checked


def save_enrolled_pubkeys(pubkeys: dict[str, str]) -> None:
    checked = check_activation_pubkeys(pubkeys)
    put((config.folder() / OPERATOR_KEYS_FILE).resolve(), encode(checked))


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
    "Set `disabled_optimizers='statistics_propagation,common_subplan'` before querying views directly.\n\n"
    "## Unsealed Read Verification & Fusion Tools\n\n"
    "- `labs/<assay>/` holds unsigned original lab files (aligned, indexed BAM/CRAM or unaligned HiFi movie BAMs).\n"
    "- For operator-released, manifest-pinned aligned, indexed BAM/CRAM files (with `genome-engine` installed), run "
    "`python -m engine.reads.donor_cli --donor-dir . --fasta <GRCh38.fa> "
    "--kind allele|reference|phase|mosaic|sentinel --allele <chr:pos:ref:alt> "
    "[--partner <chr:pos:ref:alt>] [--ploidy <n>] [--assay <assay_id>] "
    "[--reference-digest <sha256>] [--verify-full-sha256]`. "
    "By default `fast_custody` checks regular-file custody, manifest byte sizes, BGZF EOF/CRAM headers, and the "
    "`.fai` digest (`alignment_digest_verified=false`); pass `--verify-full-sha256` to verify full file digests "
    "against the manifest. `--reference-digest` defaults to Broad GRCh38; for aligned HiFi BAMs using the pinned "
    "HiFi `grch38_no_alt.fa`, pass `--reference-digest d2b7be348fb20af46461855faec64dfbd21532620bd125783df050180446055e`. "
    "`--partner` is required for `--kind phase`; `--ploidy` is required on chrX/chrY/chrM; `--kind sentinel` runs "
    "`kmer_sentinel` across unmapped, low-MAPQ, and false-duplication reads of an aligned, indexed BAM/CRAM. "
    "`donor_cli` cannot check unaligned HiFi movie BAMs or locally aligned copies in a synced folder (replacing a "
    "file or placing an unregistered file under `labs/` fails custody); the operator must release an aligned, "
    "indexed file. `--assay <id>` filters single-file assays; folders whose manifest pins multiple `.bam`/`.cram` "
    "files under one assay (such as multi-movie HiFi deliveries) are not currently supported by `donor_cli --donor-dir .`.\n"
    "- Every `donor_cli` / `kmer_sentinel` verdict is stamped `unsealed_observation=True` and "
    "`cannot_override_signed_claim=True`; agreement between assays in duplicated sequence is not confirmation.\n"
    "- Paired HiFi+SR genotype-likelihood late fusion (`python -m engine.ingest.late_fusion`) is a separate "
    "operator/benchmark VCF tool that never replaces signed `genome.duckdb` claims.\n"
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
    return state_root / "genome-sync" / "floors" / f"{sha(donor_id.encode())}.json"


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


def floor_lock(donor_id: str):
    """Guards the floor, which every folder of the donor shares. Taken after `control_lock`, never before it.

    A folder that publishes a report holds it from the check of the floor until the report is in place.
    So another folder cannot record a withdrawal in between.
    """
    return lock(floor_path(donor_id).with_suffix(".lock"))


def save_floor(
    donor_id: str,
    current: dict[str, Any],
    raw_current: bytes,
    *,
    manifest: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Monotonically advance and fsync the external anti-rollback floor. The caller holds `floor_lock`."""
    prior = load_floor(donor_id) or {}
    if prior:
        wire.check_current_transition(current, raw_current, floor=prior)
    if manifest is not None:
        wire.check_manifest_withdrawal_floor(manifest, prior or None)
    withdrawn = {
        entry["generation"]: entry["manifest_sha256"]
        for entry in (*prior.get("withdrawn_generations", ()), *current["withdrawn_generations"])
    }
    seen = {**prior.get("seen_generations", {}), **{str(generation): digest for generation, digest in withdrawn.items()}}
    if current["active_generation"] is not None:
        seen[str(current["active_generation"])] = current["active_manifest_sha256"]
    epoch, ledger = prior.get("highest_withdrawal_epoch"), prior.get("highest_withdrawal_ledger_sha256")
    if manifest is not None and (epoch is None or manifest["withdrawal_epoch"] > epoch):
        epoch, ledger = manifest["withdrawal_epoch"], manifest["applied_ledger_sha256"]

    doc: dict[str, Any] = {
        "schema_version": FLOOR_SCHEMA,
        "donor_id": donor_id,
        "highest_control_seq": current["control_seq"],
        "last_current_sha256": sha(raw_current),
        "minimum_generation": max(current["minimum_generation"], prior.get("minimum_generation", 0)),
        "withdrawn_generations": [
            {"generation": generation, "manifest_sha256": digest} for generation, digest in sorted(withdrawn.items())
        ],
        "seen_generations": seen,
    }
    if epoch is not None:
        doc |= {"highest_withdrawal_epoch": epoch, "highest_withdrawal_ledger_sha256": ledger}
    put(floor_path(donor_id), encode(doc))
    return doc


def control_lock(root: Path):
    """Guards CURRENT.json, state.json and the files that follow them. Never held during SQL or a download.

    A reader takes it too, to finish an interrupted activation while a sync may hold `sync.lock` for hours.
    """
    return lock(state_dir(root) / CONTROL_LOCK)


def sync_lock(root: Path):
    """One sync per folder, from sweep through activation."""
    return lock(
        state_dir(root) / SYNC_LOCK,
        blocking=False,
        busy="another genome-sync is already running on this folder",
    )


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
    return doc


def _save_state(root: Path, state: dict[str, Any]) -> None:
    put(state_path(root), encode(state))


def _last_installed(state: dict[str, Any] | None) -> tuple[int | None, str | None, str | None]:
    """Generation, plan digest and database digest of the last results that were active in this folder."""
    state = state or {}
    kind = "active" if state.get("active_generation") is not None else "last_active"
    return state.get(f"{kind}_generation"), state.get(f"{kind}_plan_sha256"), state.get(f"{kind}_db_sha256")


def is_withdrawn(current: dict[str, Any], generation: int) -> bool:
    return (
        generation < current["minimum_generation"]
        or any(entry["generation"] == generation for entry in current["withdrawn_generations"])
        or wire.has_blocking_withdrawn_notice(current, generation)
    )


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
    if floor is not None:
        wire.check_current_transition(current, raw_current, floor=floor)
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
            path = Path(dirpath) / name
            if not path.is_symlink():
                os.chmod(path, 0o444)
        os.chmod(dirpath, 0o555)


def _bullet(label: str, text: str, limit: int = 160) -> str:
    body = label + " ".join(text.split())
    raw = body.encode()
    if len(raw) > limit:
        body = raw[: limit - 3].decode(errors="ignore") + "..."
    return f"- {body}"


_SCHEMA_LINK = f"[{EVIDENCE_GUIDE}]({EVIDENCE_GUIDE})"


def _active_guide_inputs(
    root: Path, state: dict[str, Any], pubkeys: dict[str, str] | None, *, current_manifest_sha256: str | None = None,
) -> tuple[str | None, list[str]]:
    """A control refresh can keep older results active while a new release is pending."""
    if state.get("status") != "ACTIVE":
        return None, []
    schema = state.get("active_report_items_schema")
    owned = state.get("owned_labs") or {}
    if schema is not None:
        require(
            isinstance(schema, str) and schema in wire.ACCEPTED_REPORT_ITEMS_SCHEMAS,
            "corrupt active_report_items_schema in state.json",
        )
        if not owned:
            return schema, []
    # If lab-first sync already installed reads for the current control release while results stay pending,
    # preserve those installed reads in START_HERE.md instead of filtering them against the older results manifest.
    if (
        current_manifest_sha256 is not None
        and state.get("labs_manifest_sha256") == current_manifest_sha256
        and isinstance(owned, dict)
    ):
        if schema is None:
            try:
                _, manifest, _ = wire.verify_manifest(
                    read(generation_dir(root, state["active_prefix"]) / "manifest.json"),
                    pubkeys=resolve_pubkeys(pubkeys), expected_donor_id=state["donor_id"],
                    expected_generation=state["active_generation"], expected_manifest_sha256=state["active_manifest_sha256"],
                )
                schema = manifest["report_items_schema"]
            except (OSError, Refused):
                schema = wire.REPORT_ITEMS_V2_SCHEMA
        paths = []
        for rel, record in owned.items():
            require(isinstance(record, dict), "corrupt owned_labs record")
            size = integer(record.get("bytes"), 1)
            with suppress(OSError):
                info = (root / rel).stat()
                if stat.S_ISREG(info.st_mode) and info.st_size == size:
                    paths.append(rel)
        return schema, sorted(paths)
    try:
        _, manifest, _ = wire.verify_manifest(
            read(generation_dir(root, state["active_prefix"]) / "manifest.json"),
            pubkeys=resolve_pubkeys(pubkeys), expected_donor_id=state["donor_id"],
            expected_generation=state["active_generation"], expected_manifest_sha256=state["active_manifest_sha256"],
        )
    except (OSError, Refused):
        # A damaged or revoked local release must remain repairable. Advertise no unverified paths.
        return schema or wire.REPORT_ITEMS_V2_SCHEMA, []
    return manifest["report_items_schema"], _guide_lab_paths(root, state, manifest)


def render_start_here(
    current: dict[str, Any],
    state: dict[str, Any],
    *,
    report_items_schema: str | None = None,
    lab_paths: Collection[str] = (),
) -> str:
    """Render START_HERE.md for the committed or proposed state."""
    notices = current["notices"]
    if state["status"] == "WITHDRAWN":
        reasons = [
            _bullet(f"Gen {entry['generation']}: ", entry["reason"]) for entry in current["withdrawn_generations"][-3:]
        ] or [
            _bullet(
                f"Gen {notice['target_generation']}: "
                if type(notice.get("target_generation")) is int else "",
                notice["text"],
            )
            for notice in notices[-3:] if notice["severity"] == "withdrawn"
        ]
        text = (
            "# Genome Results WITHDRAWN\n\n"
            "**DO NOT CITE prior printouts, reports, or databases from this folder.**\n"
            "`donor_report.txt` has been removed until a verified replacement is installed.\n\n"
            "## Action required\n"
            "Run `genome-sync sync --only results` to fetch the replacement release.\n\n"
            "## Withdrawal notice\n"
            + ("\n".join(reasons) or "- A prior release was withdrawn by the operator.")
            + f"\n\nSchema guide: {_SCHEMA_LINK}\n"
        )
    elif state["status"] == "WAITING":
        lines = [
            _bullet(
                f"[{notice['severity']} gen {notice['target_generation']}] "
                if type(notice.get("target_generation")) is int else f"[{notice['severity']}] ",
                notice["text"],
            )
            for notice in notices[-3:]
        ]
        text = (
            "# Genome Results Pending (WAITING)\n\n"
            "No active verified generation is currently installed in this folder.\n"
            "Do not treat the absence of files as negative genetic findings.\n\n"
            "## Action required\n"
            "Run `genome-sync sync --only results` to download and verify the latest release.\n"
            + ("\n## Notices\n" + "\n".join(lines) + "\n" if lines else "")
            + f"\nSchema guide: {_SCHEMA_LINK}\n"
        )
    else:
        folder = f"{GENERATIONS_DIR}/{state['active_prefix']}"
        schema = report_items_schema if report_items_schema is not None else state.get("active_report_items_schema")
        return wire.render_active_start_here(
            db_rel=f"{folder}/{DB}", report_name=REPORT, items_rel=f"{folder}/report_items.json",
            evidence_guide=EVIDENCE_GUIDE, assays=state["assays"], lab_paths=list(lab_paths),
            notices=notices,
            report_items_schema=wire.REPORT_ITEMS_SCHEMA if schema is None else schema,
        )
    require(len(text.encode()) <= wire.START_HERE_MAX_BYTES, f"START_HERE.md exceeded its {wire.START_HERE_MAX_BYTES}-byte budget")
    return text


_DEFAULT_EVIDENCE_HEADER = b"# Evidence & Schema Reference\n"


def _ensure_evidence_md(root: Path, *, refresh_default: bool = False) -> None:
    target = root / EVIDENCE_GUIDE
    desired = DEFAULT_EVIDENCE_MD.encode("utf-8")
    if not exists(target):
        put(target, desired, mode=0o644)
    elif refresh_default:
        existing = read(target)
        if existing.startswith(_DEFAULT_EVIDENCE_HEADER) and existing != desired:
            put(target, desired, mode=0o644)


def _publish_root(root: Path, manifest: dict[str, Any], gen_dir: Path, guide: str) -> None:
    """Copy the committed generation's guides, survey and report to the donor folder. Safe to repeat.

    The report goes last. Activation deletes the old one before it commits `state.json`, so a
    missing report always means that this step has not finished, and an old report never stands
    beside a new state.
    """
    files = {entry["logical_path"]: entry for entry in manifest["files"]}
    if EVIDENCE_GUIDE not in files:
        _ensure_evidence_md(root, refresh_default=True)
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
    state = prior_state or {}
    active_gen, active_sha = current["active_generation"], current["active_manifest_sha256"]
    local_gen = state.get("active_generation")
    checked_gen = local_gen if local_gen is not None else state.get("last_active_generation")
    invalidated = state.get("status") == "WITHDRAWN" or (checked_gen is not None and is_withdrawn(current, checked_gen))

    if active_gen is None:
        if invalidated or current["withdrawn_generations"] or wire.has_blocking_withdrawn_notice(current, None):
            return "WITHDRAWN", None
        return "WAITING", None

    invalidated = invalidated or wire.has_blocking_withdrawn_notice(current, active_gen)
    if (local_gen, state.get("active_manifest_sha256")) == (active_gen, active_sha) and not invalidated:
        return "ACTIVE", None

    pending = {
        "target_generation": active_gen,
        "target_manifest_sha256": active_sha,
        "target_manifest_prefix": current["manifest_prefix"],
        "control_seq": current["control_seq"],
    }
    if invalidated:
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
) -> dict[str, Any]:
    """Verify and accept a signed `CURRENT.json`.

    Unlinks `donor_report.txt` and our `survey.md` BEFORE committing `WAITING` or `WITHDRAWN`.
    """
    root = root.resolve()
    mkdir(root)
    resolved = resolve_pubkeys(pubkeys)
    _, current, _ = wire.verify_current(
        raw_current, pubkeys=resolved, expected_donor_id=expected_donor_id
    )
    donor_id = current["donor_id"]
    now = _now_utc()

    with control_lock(root):
        check_transition(root, raw_current, current, pubkeys=resolved)
        prior_state = load_local_state(root)
        if prior_state is not None:
            require(prior_state["donor_id"] == donor_id, "local state donor_id mismatch")

        status, unresolved = _effective_status(current, prior_state)

        # 1. Pre-render START_HERE.md BEFORE mutating local state so budget errors can never half-commit.
        prior = prior_state or {}
        kept = prior if status == "ACTIVE" else {}
        last_gen, last_plan, last_db = _last_installed(prior_state)
        active_schema, lab_paths = _active_guide_inputs(
            root, kept, resolved, current_manifest_sha256=current.get("active_manifest_sha256"),
        )
        new_state: dict[str, Any] = {
            "schema_version": STATE_SCHEMA,
            "donor_id": donor_id,
            "status": status,
            "control_seq": current["control_seq"],
            "current_sha256": sha(raw_current),
            **{
                name: kept.get(name)
                for name in ("active_generation", "active_manifest_sha256", "active_prefix", "active_plan_sha256", "active_db_sha256")
            },
            "active_report_items_schema": active_schema,
            "last_active_generation": last_gen,
            "last_active_plan_sha256": last_plan,
            "last_active_db_sha256": last_db,
            "assays": kept.get("assays", []),
            "owned_generations": prior.get("owned_generations", []),
            "owned_labs": prior.get("owned_labs", {}),
            "labs_manifest_sha256": prior.get("labs_manifest_sha256"),
            "retained_labs": prior.get("retained_labs", {}),
            "owns_survey": bool(prior.get("owns_survey")),
            "unresolved_control": unresolved,
            "checked_at": now,
        }
        if status != "ACTIVE" and prior_state and prior_state.get("pending_survey_sha256"):
            new_state["pending_survey_sha256"] = list(prior_state["pending_survey_sha256"])
        guide_text = render_start_here(current, new_state, lab_paths=lab_paths)

        # 2. Advance external anti-rollback floor FIRST so a crash can never lose floor progress.
        with floor_lock(donor_id):
            save_floor(donor_id, current, raw_current)

        # 3. Unlink donor_report.txt BEFORE committing WAITING/WITHDRAWN! A failure must not stop the
        # commit. `reclaim_generations` below tries again and reports it.
        if status != "ACTIVE":
            with suppress(OSError):
                _unlink_root_copies(root, prior_state)

        # 4. Persist verbatim CURRENT.json, local state.json, EVIDENCE.md, and START_HERE.md.
        put(current_path(root), raw_current, mode=0o600)
        _save_state(root, new_state)
        guide_error: OSError | None = None
        try:
            active_prefix = new_state.get("active_prefix")
            manifest_owns_guide = bool(
                active_prefix and exists(generation_dir(root, active_prefix) / EVIDENCE_GUIDE)
            )
            _ensure_evidence_md(root, refresh_default=not manifest_owns_guide)
            put(root / GUIDE, guide_text.encode("utf-8"), mode=0o644)
        except OSError as exc:  # A read-only donor folder must not keep withdrawn results. Raised below.
            guide_error = exc

    # At-rest withdrawal deletion (Decision #2): immediately delete withdrawn generations/g<N>-<sha>/
    # so direct DuckDB cannot read withdrawn rows.
    try:
        if status == "WITHDRAWN" or (status != "ACTIVE" and (exists(root / REPORT) or exists(root / SURVEY))):
            reclaim_generations(root)
            new_state = load_local_state(root) or new_state
    finally:
        if guide_error is not None:
            raise guide_error
    return new_state


def _verify_generation_files(folder: Path, manifest: dict[str, Any]) -> dict[str, Any] | None:
    """Verify every listed file, `report_items.json` and `changes.json`. Return the changes document, if any."""
    files = {entry["logical_path"]: entry for entry in manifest["files"]}
    for rel, entry in sorted(files.items()):
        check(folder / rel, entry["sha256"], entry["bytes"])
    wire.verify_report_items(
        read(folder / "report_items.json"),
        expected_assays=[assay["assay_id"] for assay in manifest["assays"]],
        expected_layout_sha256=manifest["report_layout_sha256"],
        expected_schema=manifest["report_items_schema"],
    )
    if manifest["changes_sha256"] is None:
        return None
    changes = decode_changes(read(folder / CHANGES_FILE, manifest["changes_sha256"]))
    require(changes["donor_id"] == manifest["donor_id"], "changes.json donor_id mismatch")
    require(
        snapshot(changes, "current") == (manifest["generation"], manifest["plan_sha256"], files[DB]["sha256"]),
        "changes.json current snapshot mismatch",
    )
    return changes


def _check_interval(
    changes: dict[str, Any], generation: int, current: dict[str, Any], prior_state: dict[str, Any] | None
) -> None:
    """Refuse a comparison that names the release installed here but not its content.

    A comparison with an earlier release is fine if this one was withdrawn or is not the direct predecessor.
    """
    previous = _last_installed(prior_state)
    if previous[0] is None or previous[0] >= generation:
        return
    direct = previous[0] + 1 == generation and not is_withdrawn(current, previous[0])
    if direct or changes["previous"]["generation"] == previous[0]:
        require(snapshot(changes, "previous") == previous, "changes.json interval mismatch against prior generation")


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


def _matching_labs(root: Path, owned: dict[str, Any], desired: dict[str, Any]) -> dict[str, str]:
    """Map current desired lab paths to owned keys, recognizing case-insensitive respellings on disk."""
    require(isinstance(owned, dict), "corrupt owned_labs in state.json")
    parsed: dict[str, tuple[str, int]] = {}
    for rel, record in owned.items():
        require(isinstance(record, dict), "corrupt owned_labs record")
        parsed[rel] = (hexdigest(record.get("sha256")), integer(record.get("bytes"), 1))
    respelled = respelled_labs(root, owned.keys(), desired.keys())
    matched: dict[str, str] = {}
    for rel, want in desired.items():
        owner = rel if rel in parsed else respelled.get(rel)
        if owner is not None and parsed[owner] == (want["sha256"], want["bytes"]):
            matched[rel] = owner
    return matched


def _guide_lab_paths(root: Path, state: dict[str, Any], manifest: dict[str, Any]) -> list[str]:
    """Check recorded pins and presence without rehashing whole reads on a control refresh."""
    desired = lab_records(manifest)
    paths = []
    for rel in _matching_labs(root, state.get("owned_labs", {}), desired):
        with suppress(OSError):
            info = (root / rel).stat()
            if stat.S_ISREG(info.st_mode) and info.st_size == desired[rel]["bytes"]:
                paths.append(rel)
    return sorted(paths)


def respelled_labs(root: Path, owned: Collection[str], desired: Collection[str]) -> dict[str, str]:
    """Names of `desired` that reach the file of an `owned` name, because the disk ignores upper and lower case.

    Maps the new name to the old one. Two real files stay two, even as hard links of each other.
    """

    def same_entry(new: str, old: str) -> bool:
        if not (exists(root / new) and exists(root / old) and os.path.samestat(os.lstat(root / new), os.lstat(root / old))):
            return False
        folder = root
        for name, before in zip(new.split("/"), old.split("/"), strict=True):
            if name != before:
                return not {name, before} <= set(os.listdir(folder))
            folder /= name
        return False

    leaving = {wire._path_alias(rel): rel for rel in set(owned) - set(desired)}
    pairs = {rel: leaving.get(wire._path_alias(rel)) for rel in set(desired) - set(owned)}
    return {new: old for new, old in pairs.items() if old is not None and same_entry(new, old)}


def _respell(root: Path, rel: str) -> None:
    """Write each folder and the file of `rel` as the release does. Each step is one rename of one entry."""
    folder = root
    for name in rel.split("/"):
        entries = os.listdir(folder)
        if name not in entries:
            stored = next((entry for entry in entries if wire._path_alias(entry) == wire._path_alias(name)), None)
            if stored is None:
                return  # The old reads have left. The new ones arrive with the right name.
            os.rename(folder / stored, folder / name)
            sync_dir(folder)
        folder /= name


def _link_depth(path: Path) -> int:
    depth = 0
    while path.is_symlink():
        path = path.parent / os.readlink(path)
        depth += 1
    return depth


def _retain(path: Path, slot: Path, observed_sha: str, size: int, managed: set[Path]) -> None:
    """Move reads to their slot in `_retained/`.

    If the donor put a link in their place, the slot must keep the bytes that the link shows now. A hard link
    does that without space: a sync replaces a name and never writes into a file. From another disk, the slot
    links to the donor's own file, or gets a copy if that file is in a `managed` folder, where a later
    release can replace it. The donor's file stays where it is, with its mode.
    """
    if not path.is_symlink():
        rename(path, slot)
        os.chmod(slot, 0o400)
        return
    if not matches(slot, observed_sha, size):  # An interrupted move has filled the slot already.
        if exists(slot):
            remove(slot)
        mkdir(slot.parent)
        target = path.resolve(strict=True)
        try:
            os.link(target, slot)
        except OSError:  # Another disk, or one without hard links.
            if managed.isdisjoint(target.parents):
                slot.symlink_to(target)
            else:
                copy(target, slot, observed_sha)
        sync_dir(slot.parent)
    remove(path)


def install_labs(
    root: Path,
    manifest: dict[str, Any],
    moves: list[tuple[str, Path]],
    *,
    prune: bool,
    pubkeys: dict[str, str] | None = None,
) -> None:
    """Move verified staged reads into place. Replaced and retired reads go to `_retained/`, or away with `prune`.

    The first commit records what goes to `_retained/`. The second one claims the new reads, when the old
    ones are gone and before the first new one arrives. So `owned_labs` always has the digest of the file
    in place. After an interruption the same steps finish the work.

    Reads that only change between upper and lower case stay in place on a disk that ignores case.
    """
    desired = lab_records(manifest)
    with control_lock(root):
        state = load_local_state(root)
        require(state is not None, "missing .genome-sync/state.json")
        assert state is not None
        _, current = load_local_current(root, pubkeys=pubkeys, expected_donor_id=state["donor_id"])
        require(current is not None, "missing .genome-sync/CURRENT.json")
        assert current is not None
        owned, retained = state["owned_labs"], dict(state["retained_labs"])
        arriving = {rel for rel, _ in moves}
        respelled = respelled_labs(root, owned, desired)
        # One file can have an old and a new name here. It leaves once, by the old one, or not at all.
        staying = respelled.keys() | {old for new, old in respelled.items() if new not in arriving}
        leaving = sorted(rel for rel in (arriving | (owned.keys() - desired.keys())) - staying if exists(root / rel))
        managed = {
            folder.resolve() for rel in {*owned, *desired} for folder in (root / rel).parents if folder.is_relative_to(root)
        }
        slots: dict[str, str] = {}
        for rel in [] if prune else leaving:
            with (root / rel).open("rb") as source:
                observed = hashlib.file_digest(source, "sha256").hexdigest()
            expected = owned.get(rel, {}).get("sha256", observed)
            slots[rel] = retained_slot(root, rel, observed, retained)
            retained[slots[rel]] = {
                "original_path": rel,
                "expected_sha256": expected,
                "observed_sha256": observed,
                "bytes": (root / rel).stat().st_size,
                "damaged": observed != expected,
            }
        installed = {
            **state,
            "owned_labs": desired,
            "labs_manifest_sha256": current.get("active_manifest_sha256"),
            "retained_labs": retained,
        }
        if state["status"] == "ACTIVE" and state.get("active_report_items_schema") is None:
            installed["active_report_items_schema"], _ = _active_guide_inputs(root, state, pubkeys)
        # Preflight the budget now. The guide is published only after every verified read is in place.
        guide_text = render_start_here(current, installed, lab_paths=desired)
        _save_state(root, {**state, "retained_labs": retained})

        # A link to other reads that leave goes before them, while it still leads somewhere.
        for rel in leaving if prune else sorted(leaving, key=lambda rel: _link_depth(root / rel), reverse=True):
            if prune:
                remove(root / rel, prune_to=root)
            else:
                record = retained[slots[rel]]
                _retain(root / rel, root / slots[rel], record["observed_sha256"], record["bytes"], managed)
                prune_empty_parents(root / rel, root)
        for rel in respelled:
            _respell(root, rel)
        _save_state(root, installed)
        for rel, staged in moves:
            rename(staged, root / rel)
        put(root / GUIDE, guide_text.encode("utf-8"), mode=0o644)
    reclaim_generations(root, prune_retained=prune)


def activate_generation(
    root: Path,
    raw_current: bytes,
    raw_manifest: bytes,
    staged_gen_dir: Path,
    *,
    pubkeys: dict[str, str] | None = None,
    expected_donor_id: str | None = None,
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

    with control_lock(root):
        try:
            floor = check_transition(root, raw_current, current, pubkeys=resolved)
            wire.check_manifest_withdrawal_floor(manifest, floor)
            prior_state = load_local_state(root)
            if prior_state is not None:
                require(prior_state["donor_id"] == donor_id, "local state donor_id mismatch")

            files = {entry["logical_path"]: entry for entry in manifest["files"]}
            require(not (root / GENERATIONS_DIR).is_symlink(), "generations directory cannot be a symlink")
            require(not staged_gen_dir.is_symlink(), "staged generation directory cannot be a symlink")
            for path in staged_gen_dir.rglob("*"):
                require(not path.is_symlink(), f"staged generation contains symlink {path.name}")
            staged = {path.relative_to(staged_gen_dir).as_posix() for path in staged_gen_dir.rglob("*") if not path.is_dir()}
            require(staged - {"manifest.json"} == set(files), "staged generation file set mismatch")
            changes = _verify_generation_files(staged_gen_dir, manifest)
            if changes is not None:
                _check_interval(changes, active_gen, current, prior_state)

            # Verify signed tables, signed views (D12 scratch fallback), _guard CTEs, and flat main schema BEFORE activation!
            with _connect_readonly(staged_gen_dir / DB) as db, _connect_scratch() as scratch:
                wire.verify_signed_database(manifest, db, scratch_db=scratch)

            target_dir = generation_dir(root, prefix)
            mkdir(target_dir.parent)

            prior = prior_state or {}
            db_sha, plan_sha = files[DB]["sha256"], manifest["plan_sha256"]
            new_state: dict[str, Any] = {
                "schema_version": STATE_SCHEMA,
                "donor_id": donor_id,
                "status": "ACTIVE",
                "control_seq": current["control_seq"],
                "current_sha256": sha(raw_current),
                "active_generation": active_gen,
                "active_manifest_sha256": active_sha,
                "active_prefix": prefix,
                "active_plan_sha256": plan_sha,
                "active_db_sha256": db_sha,
                "active_report_items_schema": manifest["report_items_schema"],
                "last_active_generation": active_gen,
                "last_active_plan_sha256": plan_sha,
                "last_active_db_sha256": db_sha,
                "assays": [assay["assay_id"] for assay in manifest["assays"]],
                "owned_generations": list(dict.fromkeys((*prior.get("owned_generations", []), prefix))),
                "owned_labs": prior.get("owned_labs", {}),
                "labs_manifest_sha256": prior.get("labs_manifest_sha256"),
                "retained_labs": prior.get("retained_labs", {}),
                "owns_survey": SURVEY in files,
                "unresolved_control": None,
                "checked_at": _now_utc(),
            }
            guide_text = render_start_here(current, new_state, lab_paths=_guide_lab_paths(root, new_state, manifest))

            # Verify the shared floor under floor_lock BEFORE renaming staging into generations/<prefix>,
            # then commit floor -> CURRENT.json -> state.json and publish root files atomically under floor_lock.
            with floor_lock(donor_id):
                floor = load_floor(donor_id)
                if floor is not None:
                    wire.check_current_transition(current, raw_current, floor=floor)
                    wire.check_manifest_withdrawal_floor(manifest, floor)
                if staged_gen_dir.resolve() == target_dir.resolve():
                    check(target_dir / "manifest.json", active_sha)  # Installed already, and read-only.
                else:
                    put(staged_gen_dir / "manifest.json", raw_manifest)
                    remove_tree(target_dir)  # Damaged or never committed. The verified copy is staged.
                    os.replace(staged_gen_dir, target_dir)
                    _chmod_readonly_tree(target_dir)
                    sync_dir(target_dir.parent)
                save_floor(donor_id, current, raw_current, manifest=manifest)
                survey = files.get(SURVEY)
                if (
                    survey is not None
                    and exists(root / SURVEY)
                    and not prior.get("owns_survey")
                    and not matches(root / SURVEY, survey["sha256"], survey["bytes"])
                ):
                    # Preserve a donor-authored survey.md under _retained/ rather than overwriting it silently.
                    donor_survey = read(root / SURVEY)
                    put(root / retained_slot(root, SURVEY, sha(donor_survey), {}), donor_survey, mode=0o644)
                if prior.get("active_manifest_sha256") != active_sha:
                    _unlink_root_copies(root, prior_state)
                put(current_path(root), raw_current, mode=0o600)
                _save_state(root, new_state)
                _publish_root(root, manifest, target_dir, guide_text)
        except Refused:
            gen_root = root / GENERATIONS_DIR
            if (
                staged_gen_dir.name.startswith(".staging-")
                and staged_gen_dir.parent == gen_root
                and not gen_root.is_symlink()
                and not staged_gen_dir.is_symlink()
                and exists(staged_gen_dir)
            ):
                floor = load_floor(donor_id)
                if floor is not None:
                    try:
                        wire.check_current_transition(current, raw_current, floor=floor)
                        wire.check_manifest_withdrawal_floor(manifest, floor)
                    except Refused:
                        if not gen_root.is_symlink() and not staged_gen_dir.is_symlink():
                            remove_tree(staged_gen_dir)
            raise

    reclaim_generations(root)
    return load_local_state(root) or new_state


def reclaim_generations(
    root: Path,
    *,
    prune_retained: bool = False,
    partials: bool = False,
    keep: Path | None = None,
    resume: str | None = None,
) -> list[str]:
    """Retain only the single active generation.

    Lists real `generations/g<N>-<sha12>` directories (closing crash leaks between os.replace and
    state.json commit) and strictly validates every prefix before removal. Tries every file, then
    raises CleanupFailed if anything is left.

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

    def commit(state: dict[str, Any], updates: dict[str, Any]) -> None:
        """Save the state if `updates` change it. An empty `pending_survey_sha256` is left out."""
        updated = {**state, **updates}
        if not updated.get("pending_survey_sha256"):
            updated.pop("pending_survey_sha256", None)
        if updated != state:
            _save_state(root, updated)

    with control_lock(root):
        state = load_local_state(root)
        require(not (root / GENERATIONS_DIR).is_symlink(), "generations directory cannot be a symlink")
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
            finish()
            unknown = [f"{GENERATIONS_DIR}/{name}" for name in installed if _GEN_PREFIX_RE.fullmatch(name)]
            unknown += [REPORT] if left(REPORT) else []
            require(
                not unknown,
                f"{state_path(root)} is missing, so {', '.join(unknown)} may be withdrawn. Do not use them. "
                "Run genome-sync sync --only results",
            )
            return removed
        active = state["status"] == "ACTIVE"
        keep_prefix = state.get("active_prefix") if active else None
        owned = [_validate_gen_prefix(p) for p in state.get("owned_generations", [])]
        candidates = {*owned, *filter(_GEN_PREFIX_RE.fullmatch, installed)}
        matched_delivered_survey = False
        pending_survey_hashes: list[str] = list(state.get("pending_survey_sha256") or ())
        proofs: set[str] = set()  # Releases whose survey.md may be the only proof of what the root copy is.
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
                            proofs.add(prefix)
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
        survey_left = not active and left(SURVEY)
        survey_claim = {
            "owns_survey": (bool(state.get("owns_survey")) or matched_delivered_survey) and (active or survey_left),
            "pending_survey_sha256": pending_survey_hashes if survey_left else [],
        }
        # The generations can be the only proof that survey.md was delivered, so record it before they go.
        try:
            commit(state, survey_claim)
            claimed = True
        except OSError:
            claimed = False
        for prefix in sorted(candidates - {keep_prefix}):
            # Delete all withdrawn genomic results immediately, even on a full disk. If root/survey.md is still
            # present and its owner is neither known nor on record, keep only survey.md itself as the proof.
            if (prefix in unread_survey_prefixes or (prefix in proofs and not claimed)) and left(SURVEY):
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
        if not claimed:  # The deletion can have made the space that the record needs.
            try:
                commit(state, survey_claim)
            except OSError as exc:  # The proof stays, so the next run can still tell whose survey.md this is.
                failures.append((f"{STATE_DIR}/{STATE_FILE}", exc))
                return finish()
            for prefix in sorted(proofs):
                if delete(f"{GENERATIONS_DIR}/{prefix}", remove_tree):
                    removed.append(prefix)

        updated_owned = [p for p in owned if p == keep_prefix or left(f"{GENERATIONS_DIR}/{p}")]
        retained = dict(state.get("retained_labs", {}))
        if prune_retained:
            for rel in sorted(retained):
                delete(rel, lambda path: remove(path, prune_to=root))
            retained = {rel: record for rel, record in retained.items() if left(rel)}
        commit(state, {**survey_claim, "owned_generations": updated_owned, "retained_labs": retained})
    return finish()


def _check_control_and_manifest(
    root: Path,
    *,
    pubkeys: dict[str, str] | None = None,
    expected_donor_id: str | None = None,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    """Check CURRENT.json, the external floor, the state and the manifest. Hash no data file (D11).

    Return the facts that every caller reports, the manifest and the corresponding state.
    """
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
    if is_withdrawn(current, local_gen):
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

    if not exists(root / REPORT):  # An activation was interrupted after it deleted the old report.
        with control_lock(root):
            if load_local_state(root) == state:
                # A withdrawal raises the floor first, from this folder or another one of the same donor.
                with floor_lock(donor_id):
                    floor = load_floor(donor_id)
                    if floor is not None:
                        wire.check_current_transition(current, raw_current, floor=floor)
                        wire.check_manifest_withdrawal_floor(manifest, floor)
                    _, lab_paths = _active_guide_inputs(
                        root, state, pubkeys, current_manifest_sha256=current.get("active_manifest_sha256"),
                    )
                    _publish_root(
                        root,
                        manifest,
                        gen_dir,
                        render_start_here(
                            current, state, report_items_schema=manifest["report_items_schema"],
                            lab_paths=lab_paths,
                        ),
                    )
    return {
        "donor_id": donor_id,
        "status": state["status"],
        "control_seq": current["control_seq"],
        "generation": local_gen,
        "manifest_sha256": local_sha,
        "active_prefix": local_prefix,
        "plan_sha256": manifest["plan_sha256"],
        "db_sha256": next(entry["sha256"] for entry in manifest["files"] if entry["logical_path"] == DB),
        "assays": [assay["assay_id"] for assay in manifest["assays"]],
        "notices": current["notices"],
        "checked_at": state["checked_at"],
        "db_path": str(gen_dir / DB),
        "update_available": update_available,
    }, manifest, state, current


def check_currency(
    root: Path,
    *,
    pubkeys: dict[str, str] | None = None,
    expected_donor_id: str | None = None,
) -> dict[str, Any]:
    """The check before a default `query`: currency, floor, manifest and file sizes, without whole-file hashing."""
    root = root.resolve()
    info, manifest, _, _ = _check_control_and_manifest(root, pubkeys=pubkeys, expected_donor_id=expected_donor_id)
    sizes = {entry["logical_path"]: entry["bytes"] for entry in manifest["files"]}
    for path in (Path(info["db_path"]), root / REPORT):
        require(path.is_file() and path.stat().st_size == sizes[path.name], f"{path.name} missing or size mismatch")
    return {**info, "manifest": manifest}


def verify_local(
    root: Path,
    *,
    pubkeys: dict[str, str] | None = None,
    expected_donor_id: str | None = None,
    verify_labs: bool = True,
) -> dict[str, Any]:
    """Verify results and installed reads for this release. Other reads can await a separate lab sync."""
    from .query import _connect_readonly, _connect_scratch

    root = root.resolve()
    info, manifest, state, current = _check_control_and_manifest(
        root, pubkeys=pubkeys, expected_donor_id=expected_donor_id,
    )
    _verify_generation_files(generation_dir(root, info["active_prefix"]), manifest)
    for entry in manifest["files"]:  # The copies at the top of the folder.
        if entry["logical_path"] in (EVIDENCE_GUIDE, SURVEY, REPORT):
            check(root / entry["logical_path"], entry["sha256"], entry["bytes"])
    with _connect_readonly(Path(info["db_path"])) as db, _connect_scratch() as scratch:
        tables, views = wire.verify_signed_database(manifest, db, scratch_db=scratch)
    result = {**info, "signed_tables": sorted(tables), "signed_views": sorted(views)}
    if not verify_labs:
        return result
    owned = state.get("owned_labs") or {}
    labs_manifest_sha = state.get("labs_manifest_sha256")
    if (
        labs_manifest_sha is not None
        and labs_manifest_sha == current.get("active_manifest_sha256")
        and labs_manifest_sha != info["manifest_sha256"]
    ):
        desired = owned
    else:
        desired = lab_records(manifest)
    matched = _matching_labs(root, owned, desired)
    for rel in sorted(matched):
        try:
            require((root / rel).is_file(), f"installed lab file missing or not a regular file: {rel}")
            check(root / rel, desired[rel]["sha256"], desired[rel]["bytes"])
        except OSError as exc:
            raise Refused(f"installed lab file missing or unreadable: {rel}") from exc
    # A replacement at the same path has both an old owned file and a missing new version.
    return {
        **result,
        "current_labs": sorted(matched), "stale_labs": sorted(owned.keys() - set(matched.values())),
        "missing_labs": sorted(desired.keys() - matched.keys()),
    }
