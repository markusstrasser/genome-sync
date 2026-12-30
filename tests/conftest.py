from __future__ import annotations

import ctypes
import errno
import functools
import hashlib
import io
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import uuid
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from unittest.mock import patch

import duckdb
import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from genome_sync import cli, sync, wire
from genome_sync.changes import CHANGES_SCHEMA_VERSION
from genome_sync.storage import DB, REPORT, Refused, encode, lock, sha

# A shell's background job ignores Ctrl-C, and so would every client that a test starts.
signal.signal(signal.SIGINT, signal.default_int_handler)

if sys.version_info >= (3, 14):
    from compression import zstd
else:
    from backports import zstd

SETUP_KEYS = {
    "B2_APPLICATION_KEY_ID": "setup-key-id",
    "B2_APPLICATION_KEY": "setup-application-key",
}

TEST_ACTIVE_SEED = bytes.fromhex("0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20")
TEST_BACKUP_SEED = bytes.fromhex("2122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f40")
TEST_ACTIVE_KEY_ID = "op-ed25519-2026-active"
TEST_BACKUP_KEY_ID = "op-ed25519-2026-backup"
TEST_PUBKEYS: dict[str, str] = {
    TEST_ACTIVE_KEY_ID: Ed25519PrivateKey.from_private_bytes(TEST_ACTIVE_SEED)
    .public_key()
    .public_bytes(Encoding.Raw, PublicFormat.Raw)
    .hex(),
    TEST_BACKUP_KEY_ID: Ed25519PrivateKey.from_private_bytes(TEST_BACKUP_SEED)
    .public_key()
    .public_bytes(Encoding.Raw, PublicFormat.Raw)
    .hex(),
}

GUARD_CTE = (
    "WITH _guard AS MATERIALIZED ("
    "SELECT CASE WHEN ("
    "list_contains(string_split(current_setting('disabled_optimizers'), ','), 'statistics_propagation') "
    "AND list_contains(string_split(current_setting('disabled_optimizers'), ','), 'common_subplan')"
    ") THEN 1 ELSE error("
    "'REFUSED: Run SET disabled_optimizers=''statistics_propagation,common_subplan''; "
    "before querying genome.duckdb (prevents silent wrong rows in DuckDB #29456/#30706).'"
    ") END AS _ok) "
)

SEEDS = pytest.StashKey[tuple[Path, str]]()
WORKER_SEEDS = pytest.StashKey[Path]()
CLEAN_EXIT = pytest.StashKey[bool]()
_ACTIVE_CONFIG: pytest.Config | None = None


def pytest_configure(config: pytest.Config) -> None:
    global _ACTIVE_CONFIG
    _ACTIVE_CONFIG = config


@pytest.hookimpl(optionalhook=True)
def pytest_configure_node(node) -> None:
    config = node.config
    if getattr(config.option, "collectonly", False):
        return
    gateway = getattr(node, "gateway", None)
    spec = getattr(gateway, "spec", None)
    if not getattr(spec, "popen", False):
        return
    factory = getattr(config, "_tmp_path_factory", None)
    if factory is None:
        return
    stash = config.stash
    if SEEDS not in stash:
        token = uuid.uuid4().hex
        folder = factory.mktemp(f"seeds-{token}", numbered=False)
        (folder / ".run-token").write_text(token, encoding="utf-8")
        stash[SEEDS] = (folder, token)
    folder, token = stash[SEEDS]
    node.workerinput["gs_seed_root"] = str(folder)
    node.workerinput["gs_seed_token"] = token


def pytest_sessionfinish(session: pytest.Session, exitstatus: int | pytest.ExitCode) -> None:
    passed = session.testsfailed == 0 and exitstatus in (
        pytest.ExitCode.OK,
        pytest.ExitCode.NO_TESTS_COLLECTED,
    )
    session.config.stash[CLEAN_EXIT] = passed


def pytest_unconfigure(config: pytest.Config) -> None:
    global _ACTIVE_CONFIG
    if config.stash.get(CLEAN_EXIT, False):
        if SEEDS in config.stash:
            shutil.rmtree(config.stash[SEEDS][0], ignore_errors=True)
        if WORKER_SEEDS in config.stash:
            shutil.rmtree(config.stash[WORKER_SEEDS], ignore_errors=True)
    if _ACTIVE_CONFIG is config:
        _ACTIVE_CONFIG = None


@dataclass(frozen=True)
class FakeGenomeSync:
    command: Path
    destination: Path
    environment: dict[str, str] = field(repr=False)
    config_file: Path
    donor: str
    payloads: dict[str, bytes]


class FakeRemote:
    """Offline B2 double that serves the folder FAKE_B2_ROOT. Faults come from the environment."""

    def __init__(self, donor: str, key_id: str, application_key: str, *, jobs: int = 1):
        assert key_id and application_key
        self.root = Path(os.environ["FAKE_B2_ROOT"])
        self.donor = donor

    def sizes(self) -> dict[str, int]:
        base = self.root / self.donor
        return {p.relative_to(base).as_posix(): p.stat().st_size for p in base.rglob("*") if p.is_file()}

    def _object(self, name: str) -> Path:
        if log := os.environ.get("FAKE_B2_DOWNLOAD_LOG"):
            with open(log, "a") as handle:
                print(name, file=handle)
        suffix = os.environ.get("FAKE_B2_FAIL_DOWNLOAD_SUFFIX")
        if (suffix and name.endswith(suffix)) or name not in self.sizes():
            raise Refused(f"B2 failed while downloading {name}")
        return self.root / self.donor / name

    def read(self, name: str) -> bytes:
        return self._object(name).read_bytes()

    def fetch(self, name: str, path: Path, progress) -> None:
        shutil.copyfile(self._object(name), path)
        progress(path.stat().st_size)
        swap = os.environ.get("FAKE_B2_SWAP_CURRENT_ON_DB_DOWNLOAD")
        if swap and name.endswith("genome.duckdb.zst"):
            shutil.copyfile(swap, self.root / self.donor / "CURRENT.json")


def run_cli(
    client: FakeGenomeSync, *args: str, stdin: str = "", env: dict[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    """Run one command in this process, against the offline B2 double."""
    out, err, code = io.StringIO(), io.StringIO(), 0
    with (
        patch.dict(os.environ, {**client.environment, **(env or {})}, clear=True),
        patch.object(sync, "Remote", FakeRemote),
        patch.object(sys, "stdin", io.StringIO(stdin)),
        redirect_stdout(out),
        redirect_stderr(err),
    ):
        try:
            cli.main(list(args))
        except SystemExit as exc:
            code = exc.code if isinstance(exc.code, int) else int(exc.code is not None)
            if isinstance(exc.code, str):
                print(exc.code, file=err)
    return subprocess.CompletedProcess(list(args), code, out.getvalue(), err.getvalue())


@pytest.fixture(scope="session")
def seed_root(request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory) -> Path:
    workerinput = getattr(request.config, "workerinput", None) or {}
    shared = workerinput.get("gs_seed_root")
    token = workerinput.get("gs_seed_token")
    if shared and token:
        candidate = Path(shared)
        try:
            if (candidate / ".run-token").read_text(encoding="utf-8") == token:
                return candidate
        except OSError:
            pass
    folder = tmp_path_factory.mktemp(f"seeds-{uuid.uuid4().hex}", numbered=False)
    request.config.stash[WORKER_SEEDS] = folder
    return folder


def once(seed_root: Path, name: str, build) -> Path:
    seed_root.mkdir(parents=True, exist_ok=True)
    root, done = seed_root / name, seed_root / f"{name}.done"
    with lock(seed_root / f"{name}.lock"):
        if not done.exists():
            staging = seed_root / f".{name}.tmp-{os.getpid()}-{uuid.uuid4().hex[:8]}"
            staging.mkdir()
            try:
                build(staging)
            except BaseException:
                shutil.rmtree(staging, ignore_errors=True)
                raise
            shutil.rmtree(root, ignore_errors=True)
            staging.rename(root)
            done.touch()
    return root


@functools.cache
def _darwin_clonefile():
    if sys.platform != "darwin":
        return None
    try:
        fn = ctypes.CDLL(None, use_errno=True).clonefile
    except AttributeError:
        return None
    fn.argtypes = (ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint32)
    fn.restype = ctypes.c_int
    return fn


def clone_file(source, target):
    clonefile = _darwin_clonefile()
    if clonefile is not None:
        if clonefile(os.fsencode(source), os.fsencode(target), 0x0002) == 0:
            return target
        error = ctypes.get_errno()
        if error not in (errno.EXDEV, errno.ENOTSUP, errno.EOPNOTSUPP, errno.EEXIST, errno.ENOSYS):
            raise OSError(error, os.strerror(error), source, None, target)
    return shutil.copy2(source, target)


def build_valid_duckdb(
    dest_path: Path,
    *,
    claim_rows: list[tuple[str, str, bool, float, str]] | None = None,
    withdrawal_rows: list[tuple[str, bool, str, str]] | None = None,
    assays: list[dict[str, str]] | None = None,
    extra_sql: str = "",
    include_all_core_views: bool = True,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Create a real flat-`main` `genome.duckdb` with guarded signed views and return signed digests."""
    if dest_path.exists():
        dest_path.unlink()
    if claim_rows is None:
        claim_rows = [("acmg/sf/BRCA1", "value", False, 0.99, "signed_claim")]
    if withdrawal_rows is None:
        withdrawal_rows = []
    if assays is None:
        assays = [{"assay_id": "sr_1", "platform": "illumina_sr", "calls_sha256": "3" * 64}]

    with duckdb.connect(
        str(dest_path),
        config={"disabled_optimizers": "statistics_propagation,common_subplan"},
    ) as con:
        con.execute(
            "CREATE TABLE _internal_claims ("
            "claim_id VARCHAR, status VARCHAR, is_withdrawn BOOLEAN, score DOUBLE, evidence_tier VARCHAR)"
        )
        con.execute("CREATE TABLE _internal_metadata (k VARCHAR, v VARCHAR, evidence_tier VARCHAR)")
        con.execute("CREATE TABLE _internal_prs (pgs_id VARCHAR, z_score DOUBLE, evidence_tier VARCHAR)")
        con.execute(
            "CREATE TABLE _internal_withdrawals ("
            "claim_id VARCHAR, is_withdrawn BOOLEAN, reason VARCHAR, evidence_tier VARCHAR)"
        )
        con.execute("CREATE TABLE donor_notes (note_id VARCHAR, text VARCHAR, evidence_tier VARCHAR)")
        con.execute(
            "CREATE TABLE _assay_roster ("
            "assay_id VARCHAR, platform VARCHAR, calls_sha256 VARCHAR, evidence_tier VARCHAR)"
        )

        if claim_rows:
            con.executemany("INSERT INTO _internal_claims VALUES (?, ?, ?, ?, ?)", claim_rows)
        con.execute("INSERT INTO _internal_metadata VALUES ('schema', 'genome-v1', 'signed_claim')")
        con.execute("INSERT INTO _internal_prs VALUES ('PGS000001', 0.42, 'signed_claim')")
        if withdrawal_rows:
            con.executemany("INSERT INTO _internal_withdrawals VALUES (?, ?, ?, ?)", withdrawal_rows)
        con.execute("INSERT INTO donor_notes VALUES ('n1', 'unsigned observation', 'donor_observation')")
        if assays:
            con.executemany(
                "INSERT INTO _assay_roster VALUES (?, ?, ?, 'provenance')",
                [(a["assay_id"], a["platform"], a["calls_sha256"]) for a in assays],
            )

        con.execute(
            f"CREATE VIEW claims AS {GUARD_CTE}"
            "SELECT c.claim_id, "
            "CASE WHEN w.claim_id IS NOT NULL OR c.is_withdrawn THEN 'refused' ELSE c.status END AS status, "
            "(c.is_withdrawn OR coalesce(w.is_withdrawn, false)) AS is_withdrawn, "
            "c.score, c.evidence_tier "
            "FROM main._internal_claims AS c "
            "LEFT JOIN main._internal_withdrawals AS w USING (claim_id) "
            "CROSS JOIN _guard"
        )
        con.execute(
            f"CREATE VIEW clinical_findings AS {GUARD_CTE}"
            "SELECT c.claim_id, c.status, c.is_withdrawn, c.score, c.evidence_tier "
            "FROM main.claims AS c CROSS JOIN _guard "
            "WHERE c.status = 'value' AND NOT c.is_withdrawn"
        )
        view_names = ["claims", "clinical_findings"]
        if include_all_core_views:
            con.execute(
                f"CREATE VIEW personal_prs AS {GUARD_CTE}"
                "SELECT p.pgs_id, p.z_score, p.evidence_tier "
                "FROM main._internal_prs AS p CROSS JOIN _guard"
            )
            con.execute(
                f"CREATE VIEW assessed_scope AS {GUARD_CTE}"
                "SELECT c.claim_id, c.status, c.evidence_tier "
                "FROM main.claims AS c CROSS JOIN _guard"
            )
            con.execute(
                f"CREATE VIEW uncertain_items AS {GUARD_CTE}"
                "SELECT c.claim_id, c.status, c.evidence_tier "
                "FROM main.claims AS c CROSS JOIN _guard "
                "WHERE c.status != 'value' AND NOT c.is_withdrawn"
            )
            con.execute(
                f"CREATE VIEW blind_loci AS {GUARD_CTE}"
                "SELECT m.k AS locus, m.v AS detail, m.evidence_tier "
                "FROM main._internal_metadata AS m CROSS JOIN _guard "
                "WHERE m.k = 'blind_locus'"
            )
            con.execute(
                f"CREATE VIEW withdrawn_claims AS {GUARD_CTE}"
                "SELECT w.claim_id, w.is_withdrawn, w.reason, w.evidence_tier "
                "FROM main._internal_withdrawals AS w CROSS JOIN _guard"
            )
            view_names = sorted(wire.CORE_SIGNED_VIEWS)
        if extra_sql:
            con.execute(extra_sql)
        con.execute("CHECKPOINT")

        signed_tables: list[dict[str, Any]] = []
        for tbl in sorted(wire.REQUIRED_SIGNED_TABLES):
            cur = con.execute(f"SELECT * FROM main.{tbl}")
            cols = [d[0] for d in cur.description]
            rows = cur.fetchall()
            rcount, rsha = wire.canonical_table_digest(cols, rows)
            signed_tables.append({
                "table": tbl,
                "evidence_tier": "signed_claim",
                "row_count": rcount,
                "canonical_rows_sha256": rsha,
            })

        in_clause = ", ".join(f"'{v}'" for v in view_names)
        signed_views: list[dict[str, Any]] = []
        for vname, vsql in sorted(
            con.execute(
                "SELECT view_name, sql FROM duckdb_views() "
                f"WHERE schema_name = 'main' AND NOT internal AND view_name IN ({in_clause})"
            ).fetchall()
        ):
            norm = wire.normalize_view_sql(vsql)
            signed_views.append({
                "view": vname,
                "normalized_sql": norm,
                "normalized_sql_sha256": sha(norm.encode("utf-8")),
            })

    return signed_tables, signed_views


def build_changes_doc(
    *,
    donor_id: str,
    prev_gen: int,
    prev_plan_sha: str,
    prev_db_sha: str,
    curr_gen: int,
    curr_plan_sha: str,
    curr_db_sha: str,
) -> bytes:
    doc = {
        "schema_version": CHANGES_SCHEMA_VERSION,
        "donor_id": donor_id,
        "previous": {
            "generation": prev_gen,
            "plan_sha256": prev_plan_sha,
            "genome_duckdb_sha256": prev_db_sha,
            "published_at": f"2026-12-{prev_gen:02d}T10:00:00Z",
        },
        "current": {
            "generation": curr_gen,
            "plan_sha256": curr_plan_sha,
            "genome_duckdb_sha256": curr_db_sha,
            "published_at": f"2026-12-{curr_gen:02d}T10:00:00Z",
        },
        "compared": "signed_only",
        "counts": {
            "confirmation": 0,
            "withheld": 0,
            "replaced": 0,
            "result_changed": 1,
            "gone": 0,
            "dropped": 0,
            "added": 0,
            "guidance": 0,
            "coverage": 0,
            "gap": 0,
            "answered": 0,
            "same_answer": 5,
            "unanswered_in_both": 0,
        },
        "rows": [
            {
                "change": "result_changed",
                "question": "acmg/sf/BRCA1",
                "rule": "acmg_sf",
                "gene": "BRCA1",
                "before": {"status": "refused"},
                "after": {"status": "value"},
                "dropped": [],
                "reason": None,
                "blocked_by": [],
            }
        ],
        "confirmations": [],
    }
    return encode(doc, wire=True)


def publish_generation(
    remote_root: Path,
    *,
    donor: str = "tester",
    generation: int = 1,
    control_seq: int | None = None,
    minimum_generation: int | None = None,
    withdrawn_generations: list[dict[str, Any]] | None = None,
    notices: list[dict[str, Any]] | None = None,
    assays: list[dict[str, str]] | None = None,
    labs: dict[str, tuple[str, bytes, bytes | None]] | None = None,
    claim_rows: list[tuple[str, str, bool, float, str]] | None = None,
    report_text: str | None = None,
    changes_bytes: bytes | None = None,
    changes_md: bytes | None = None,
    extra_files: dict[str, bytes] | None = None,
    key_id: str = TEST_ACTIVE_KEY_ID,
    seed: bytes = TEST_ACTIVE_SEED,
    compress_db: bool = True,
    prebuilt_db: tuple[bytes, list[dict[str, Any]], list[dict[str, Any]]] | None = None,
    withdrawal_epoch: int | None = None,
    applied_ledger_sha256: str = "a" * 64,
) -> dict[str, Any]:
    """Publish a complete valid `delivery-wire-v1` generation into `remote_root/<donor>/`."""
    if control_seq is None:
        control_seq = generation
    if minimum_generation is None:
        # D3: minimum_generation rises ONLY on withdrawal, never on routine upgrades.
        minimum_generation = max((e["generation"] + 1 for e in (withdrawn_generations or ())), default=1)
    if assays is None:
        assays = [
            {"assay_id": "sr_1", "platform": "illumina_sr", "calls_sha256": "3" * 64},
        ]
    plan_sha = hashlib.sha256(f"plan-{donor}-{generation}".encode()).hexdigest()
    layout_sha = hashlib.sha256(f"layout-{generation}".encode()).hexdigest()

    if prebuilt_db is not None:
        db_raw, signed_tables, signed_views = prebuilt_db
    else:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            db_path = tmp / DB
            signed_tables, signed_views = build_valid_duckdb(db_path, claim_rows=claim_rows, assays=assays)
            db_raw = db_path.read_bytes()

    db_sha = sha(db_raw)
    report_raw = (report_text or f"Donor Report Gen {generation}\nBRCA1: value\n").encode("utf-8")
    report_items_raw = encode(
        {
            "schema_version": wire.REPORT_ITEMS_SCHEMA,
            "assays": sorted(a["assay_id"] for a in assays),
            "layout_sha256": layout_sha,
            "paragraphs": [
                {
                    "section": "findings",
                    "items": [{"kind": "finding", "gene": "BRCA1", "status": "value"}],
                }
            ],
        },
        wire=True,
    )

    files_entries: list[dict[str, Any]] = []
    remote_blobs: dict[str, bytes] = {}

    if compress_db:
        db_zst = zstd.compress(db_raw)
        files_entries.append({
            "logical_path": DB,
            "remote_path": f"{DB}.zst",
            "compression": "zstd",
            "compressed_sha256": sha(db_zst),
            "compressed_bytes": len(db_zst),
            "sha256": db_sha,
            "bytes": len(db_raw),
        })
        remote_blobs[f"{DB}.zst"] = db_zst
    else:
        files_entries.append({
            "logical_path": DB,
            "remote_path": DB,
            "compression": "none",
            "compressed_sha256": db_sha,
            "compressed_bytes": len(db_raw),
            "sha256": db_sha,
            "bytes": len(db_raw),
        })
        remote_blobs[DB] = db_raw

    for fname, raw in ((REPORT, report_raw), ("report_items.json", report_items_raw), *(extra_files or {}).items()):
        fsha = sha(raw)
        files_entries.append({
            "logical_path": fname,
            "remote_path": fname,
            "compression": "none",
            "compressed_sha256": fsha,
            "compressed_bytes": len(raw),
            "sha256": fsha,
            "bytes": len(raw),
        })
        remote_blobs[fname] = raw

    changes_sha: str | None = None
    if changes_bytes is not None:
        changes_sha = sha(changes_bytes)
        files_entries.append({
            "logical_path": "changes.json",
            "remote_path": "changes.json",
            "compression": "none",
            "compressed_sha256": changes_sha,
            "compressed_bytes": len(changes_bytes),
            "sha256": changes_sha,
            "bytes": len(changes_bytes),
        })
        remote_blobs["changes.json"] = changes_bytes
        if changes_md is not None:
            md_sha = sha(changes_md)
            files_entries.append({
                "logical_path": "CHANGES.md",
                "remote_path": "CHANGES.md",
                "compression": "none",
                "compressed_sha256": md_sha,
                "compressed_bytes": len(changes_md),
                "sha256": md_sha,
                "bytes": len(changes_md),
            })
            remote_blobs["CHANGES.md"] = changes_md

    donor_root = remote_root / donor
    lab_entries: list[dict[str, Any]] = []
    if labs:
        for local_rel, (aid, data, idx_data) in sorted(labs.items()):
            lsha = sha(data)
            fname = local_rel.rsplit("/", 1)[-1]
            rpath = f"labs/{lsha[:16]}/{fname}"
            dst = donor_root / rpath
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.write_bytes(data)
            if idx_data is not None:
                isha = sha(idx_data)
                idx_local = local_rel + (".crai" if local_rel.endswith(".cram") else ".bai")
                idx_fname = idx_local.rsplit("/", 1)[-1]
                idx_remote = f"labs/{isha[:16]}/{idx_fname}"
                idst = donor_root / idx_remote
                idst.parent.mkdir(parents=True, exist_ok=True)
                idst.write_bytes(idx_data)
                lab_entries.append({
                    "assay_id": aid,
                    "local_path": local_rel,
                    "remote_path": rpath,
                    "sha256": lsha,
                    "bytes": len(data),
                    "index_local_path": idx_local,
                    "index_remote_path": idx_remote,
                    "index_sha256": isha,
                    "index_bytes": len(idx_data),
                })
            else:
                lab_entries.append({
                    "assay_id": aid,
                    "local_path": local_rel,
                    "remote_path": rpath,
                    "sha256": lsha,
                    "bytes": len(data),
                    "index_local_path": None,
                    "index_remote_path": None,
                    "index_sha256": None,
                    "index_bytes": None,
                })

    manifest_payload = {
        "schema_version": wire.MANIFEST_SCHEMA,
        "donor_id": donor,
        "generation": generation,
        "plan_sha256": plan_sha,
        "assays": sorted(assays, key=lambda a: a["assay_id"]),
        "files": sorted(files_entries, key=lambda e: e["logical_path"]),
        "labs": sorted(lab_entries, key=lambda e: (e["assay_id"], e["local_path"])),
        "manifest_signed_tables": signed_tables,
        "manifest_signed_views": signed_views,
        "report_items_schema": wire.REPORT_ITEMS_SCHEMA,
        "report_layout_sha256": layout_sha,
        "changes_sha256": changes_sha,
        "withdrawal_epoch": len(withdrawn_generations or ()) if withdrawal_epoch is None else withdrawal_epoch,
        "applied_ledger_sha256": applied_ledger_sha256,
        "build_provenance": {
            "engine_commit": "3cd67528e0000000000000000000000000000000",
            "k_ref_sha256": "b" * 64,
        },
    }
    raw_manifest = wire.sign_envelope(
        manifest_payload,
        domain=wire.MANIFEST_DOMAIN,
        key_id=key_id,
        private_key=seed,
    )
    manifest_sha = sha(raw_manifest)
    prefix = f"g{generation}-{manifest_sha[:12]}"

    gen_remote = donor_root / prefix
    gen_remote.mkdir(parents=True, exist_ok=True)
    (gen_remote / "manifest.json").write_bytes(raw_manifest)
    for rname, blob in remote_blobs.items():
        target = gen_remote / rname
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(blob)

    current_payload = {
        "schema_version": wire.CURRENT_SCHEMA,
        "donor_id": donor,
        "control_seq": control_seq,
        "active_generation": generation,
        "active_manifest_sha256": manifest_sha,
        "manifest_prefix": prefix,
        "minimum_generation": minimum_generation,
        "withdrawn_generations": sorted(
            withdrawn_generations or (),
            key=lambda e: (e["generation"], e["manifest_sha256"]),
        ),
        "notices": sorted(notices or (), key=lambda e: e["notice_id"]),
        "published_at": f"2026-12-29T12:{control_seq:02d}:00Z",
    }
    raw_current = wire.sign_envelope(
        current_payload,
        domain=wire.CURRENT_DOMAIN,
        key_id=key_id,
        private_key=seed,
    )
    (donor_root / "CURRENT.json").write_bytes(raw_current)

    return {
        "donor_id": donor,
        "generation": generation,
        "control_seq": control_seq,
        "plan_sha256": plan_sha,
        "db_sha256": db_sha,
        "manifest_sha256": manifest_sha,
        "manifest_prefix": prefix,
        "raw_manifest": raw_manifest,
        "raw_current": raw_current,
        "manifest": manifest_payload,
        "current": current_payload,
        "db_raw": db_raw,
        "report_raw": report_raw,
        "report_items_raw": report_items_raw,
    }


def publish_withdrawal(
    remote_root: Path,
    *,
    donor: str = "tester",
    control_seq: int,
    withdrawn_generations: list[dict[str, Any]],
    minimum_generation: int,
    notices: list[dict[str, Any]] | None = None,
    key_id: str = TEST_BACKUP_KEY_ID,
    seed: bytes = TEST_BACKUP_SEED,
) -> bytes:
    """Publish a signed `CURRENT.json` withdrawing active generation(s) (`active_generation = None`)."""
    payload = {
        "schema_version": wire.CURRENT_SCHEMA,
        "donor_id": donor,
        "control_seq": control_seq,
        "active_generation": None,
        "active_manifest_sha256": None,
        "manifest_prefix": None,
        "minimum_generation": minimum_generation,
        "withdrawn_generations": withdrawn_generations,
        "notices": notices
        if notices is not None
        else [
            {
                "notice_id": f"wd-{control_seq}",
                "severity": "withdrawn",
                "text": "Prior generation withdrawn pending recompilation.",
            }
        ],
        "published_at": f"2026-12-29T13:{control_seq:02d}:00Z",
    }
    raw_current = wire.sign_envelope(
        payload,
        domain=wire.CURRENT_DOMAIN,
        key_id=key_id,
        private_key=seed,
    )
    donor_root = remote_root / donor
    donor_root.mkdir(parents=True, exist_ok=True)
    (donor_root / "CURRENT.json").write_bytes(raw_current)
    return raw_current


@pytest.fixture
def fake_genome_sync(tmp_path: Path) -> FakeGenomeSync:
    return make_fake_genome_sync(tmp_path)


def make_fake_genome_sync(tmp_path: Path) -> FakeGenomeSync:
    donor = "tester"
    remote_root = tmp_path / "remote"
    remote_root.mkdir(parents=True, exist_ok=True)
    lab_payloads = {
        "labs/sr_1/reads.cram": b"CRAM-DATA-" + b"A" * 64,
        "labs/sr_1/reads.cram.crai": b"CRAI-IDX-" + b"B" * 32,
    }
    publish_generation(
        remote_root,
        donor=donor,
        generation=1,
        control_seq=1,
        labs={
            "labs/sr_1/reads.cram": (
                "sr_1",
                lab_payloads["labs/sr_1/reads.cram"],
                lab_payloads["labs/sr_1/reads.cram.crai"],
            )
        },
    )

    project_command = Path(os.environ["VIRTUAL_ENV"]) / "bin" / "genome-sync"
    home = tmp_path / "home"
    home.mkdir()
    config_home = tmp_path / "config"
    state_home = tmp_path / "state"
    environment = os.environ.copy()
    environment.pop("B2_APPLICATION_KEY_ID", None)
    environment.pop("B2_APPLICATION_KEY", None)
    environment.update(
        {
            "HOME": str(home),
            "XDG_CONFIG_HOME": str(config_home),
            "XDG_STATE_HOME": str(state_home),
            "FAKE_B2_ROOT": str(remote_root),
            "GENOME_SYNC_OPERATOR_KEYS": json.dumps(TEST_PUBKEYS, sort_keys=True),
            cli.DISABLE_VARIABLE: "1",
        }
    )
    return FakeGenomeSync(
        command=project_command,
        destination=tmp_path / "genome",
        environment=environment,
        config_file=config_home / "genome-sync" / "config.json",
        donor=donor,
        payloads=lab_payloads,
    )
