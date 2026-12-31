from __future__ import annotations

import functools
import io
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from unittest.mock import patch

import duckdb
import pytest

from genome_sync import cli, storage, sync, wire
from genome_sync.changes import CHANGES_SCHEMA_VERSION, COUNT_KEYS
from genome_sync.storage import DB, REPORT, Refused, encode, sha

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
    TEST_ACTIVE_KEY_ID: wire.ed25519_public_key(TEST_ACTIVE_SEED).hex(),
    TEST_BACKUP_KEY_ID: wire.ed25519_public_key(TEST_BACKUP_SEED).hex(),
}

DEFAULT_ASSAY = {"assay_id": "sr_1", "platform": "illumina_sr", "calls_sha256": "3" * 64}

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
        data = self._object(name).read_bytes()
        if name == "CURRENT.json":
            self.current_id = sha(data)
        return data

    def current_unchanged(self) -> bool:
        return sha((self.root / self.donor / "CURRENT.json").read_bytes()) == self.current_id

    def fetch(self, name: str, path: Path, progress) -> None:
        shutil.copyfile(self._object(name), path)
        progress(path.stat().st_size)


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


def build_valid_duckdb(
    dest_path: Path,
    *,
    claim_rows: list[tuple[str, str, bool, float, str]] | None = None,
    assays: list[dict[str, str]] | None = None,
    include_all_core_views: bool = True,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Create a real flat-`main` `genome.duckdb` with guarded signed views and return signed digests."""
    if dest_path.exists():
        dest_path.unlink()
    if claim_rows is None:
        claim_rows = [("acmg/sf/BRCA1", "value", False, 0.99, "signed_claim")]
    assays = assays or [DEFAULT_ASSAY]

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


def build_changes_doc(donor_id: str, previous: tuple[int, str, str], current: tuple[int, str, str]) -> bytes:
    """A `changes.json` with one changed result. Each side is (generation, plan digest, database digest)."""

    def side(generation: int, plan_sha: str, db_sha: str) -> dict[str, Any]:
        return {
            "generation": generation,
            "plan_sha256": plan_sha,
            "genome_duckdb_sha256": db_sha,
            "published_at": f"2026-12-{generation:02d}T10:00:00Z",
        }

    return encode({
        "schema_version": CHANGES_SCHEMA_VERSION,
        "donor_id": donor_id,
        "previous": side(*previous),
        "current": side(*current),
        "compared": "signed_only",
        "counts": dict.fromkeys(COUNT_KEYS, 0) | {"result_changed": 1, "same_answer": 5},
        "rows": [{
            "change": "result_changed",
            "question": "acmg/sf/BRCA1",
            "rule": "acmg_sf",
            "gene": "BRCA1",
            "before": {"status": "refused"},
            "after": {"status": "value"},
            "dropped": [],
            "reason": None,
            "blocked_by": [],
        }],
        "confirmations": [],
    })


@functools.cache
def _database(assays: bytes) -> tuple[bytes, list[dict[str, Any]], list[dict[str, Any]]]:
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / DB
        tables, views = build_valid_duckdb(path, assays=json.loads(assays))
        return path.read_bytes(), tables, views


def file_entry(name: str, raw: bytes, *, compress: bool = False) -> tuple[dict[str, Any], bytes]:
    """The manifest entry of one file and the bytes that B2 stores for it."""
    stored = zstd.compress(raw) if compress else raw
    return {
        "logical_path": name,
        "remote_path": f"{name}.zst" if compress else name,
        "compression": "zstd" if compress else "none",
        "compressed_sha256": sha(stored),
        "compressed_bytes": len(stored),
        "sha256": sha(raw),
        "bytes": len(raw),
    }, stored


def withdrawn(generation: int, manifest_sha256: str, reason: str = "recalled") -> dict[str, Any]:
    """One entry of `withdrawn_generations`."""
    return {
        "generation": generation,
        "manifest_sha256": manifest_sha256,
        "reason": reason,
        "withdrawn_at": "2026-12-29T13:00:00Z",
    }


def sign_current(
    donor: str = "tester",
    *,
    control_seq: int,
    active: tuple[int, str] | None = None,
    minimum_generation: int = 1,
    withdrawn_generations: list[dict[str, Any]] | None = None,
    notices: list[dict[str, Any]] | None = None,
    key_id: str = TEST_ACTIVE_KEY_ID,
    seed: bytes = TEST_ACTIVE_SEED,
) -> bytes:
    """A signed `CURRENT.json`. `active` is (generation, manifest digest)."""
    generation, digest = active or (None, None)
    payload = {
        "schema_version": wire.CURRENT_SCHEMA,
        "donor_id": donor,
        "control_seq": control_seq,
        "active_generation": generation,
        "active_manifest_sha256": digest,
        "manifest_prefix": f"g{generation}-{digest[:12]}" if digest else None,
        "minimum_generation": minimum_generation,
        "withdrawn_generations": sorted(withdrawn_generations or (), key=lambda e: (e["generation"], e["manifest_sha256"])),
        "notices": sorted(notices or (), key=lambda e: e["notice_id"]),
        "published_at": f"2026-12-29T12:{control_seq:02d}:00Z",
    }
    return wire.sign_envelope(payload, domain=wire.CURRENT_DOMAIN, key_id=key_id, private_key=seed)


def thin_report(assays: list[str], layout: str) -> dict[str, Any]:
    return {
        "schema_version": "report-items/v3",
        "assays": assays,
        "layout_sha256": layout,
        "paragraphs": [
            {"section": section, "items": [{"id": section, "kind": "note", "status": "info", "text": text}]}
            for section, text in (
                ("header", "Genome summary"),
                ("coverage_and_gaps", "See assessed_scope."),
                ("unassessed_and_blind_domains", "See blind_loci."),
                ("provenance_and_query_guide", "Query genome.duckdb."),
            )
        ],
    }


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
    report_text: str | None = None,
    report_schema: str = wire.REPORT_ITEMS_SCHEMA,
    changes_from: tuple[int, str, str] | None = None,
    extra_files: dict[str, bytes] | None = None,
    cas: bool = False,
    key_id: str = TEST_ACTIVE_KEY_ID,
    seed: bytes = TEST_ACTIVE_SEED,
    compress_db: bool = True,
    withdrawal_epoch: int | None = None,
    applied_ledger_sha256: str = "a" * 64,
) -> dict[str, Any]:
    """Publish a complete valid `delivery-wire-v1` generation into `remote_root/<donor>/`."""
    control_seq = generation if control_seq is None else control_seq
    if minimum_generation is None:
        # D3: minimum_generation rises ONLY on withdrawal, never on routine upgrades.
        minimum_generation = max((e["generation"] + 1 for e in (withdrawn_generations or ())), default=1)
    assays = assays or [DEFAULT_ASSAY]
    plan_sha, layout_sha = sha(f"plan-{donor}-{generation}".encode()), sha(f"layout-{generation}".encode())
    db_raw, signed_tables, signed_views = _database(encode(assays))
    roster = sorted(a["assay_id"] for a in assays)
    if report_schema == wire.REPORT_ITEMS_V2_SCHEMA:
        report = {
            "schema_version": report_schema,
            "assays": roster,
            "layout_sha256": layout_sha,
            "paragraphs": [{"section": "findings", "items": [{"kind": "finding", "gene": "BRCA1", "status": "value"}]}],
        }
    else:
        report = thin_report(roster, layout_sha)
    contents = {
        REPORT: (report_text or f"Donor Report Gen {generation}\nBRCA1: value\n").encode(),
        "report_items.json": encode(report),
        **(extra_files or {}),
    }
    changes_sha = None
    if changes_from is not None:
        contents["changes.json"] = build_changes_doc(donor, changes_from, (generation, plan_sha, sha(db_raw)))
        contents["CHANGES.md"] = f"# Changes Gen {changes_from[0]} -> Gen {generation}\n".encode()
        changes_sha = sha(contents["changes.json"])
    entries = [file_entry(DB, db_raw, compress=compress_db), *(file_entry(*item) for item in contents.items())]

    donor_root = remote_root / donor
    lab_entries: list[dict[str, Any]] = []
    for local_path, (assay_id, data, index) in sorted((labs or {}).items()):
        lab: dict[str, Any] = {"assay_id": assay_id}
        index_path = local_path + (".crai" if local_path.endswith(".cram") else ".bai")
        for part, path, raw in (("", local_path, data), ("index_", index_path, index)):
            digest = None if raw is None else sha(raw)
            remote_path = digest and f"labs/{digest[:16]}/{path.rsplit('/', 1)[-1]}"
            lab |= {
                f"{part}local_path": digest and path,
                f"{part}remote_path": remote_path,
                f"{part}sha256": digest,
                f"{part}bytes": None if raw is None else len(raw),
            }
            if raw is not None and remote_path is not None:
                (donor_root / remote_path).parent.mkdir(parents=True, exist_ok=True)
                (donor_root / remote_path).write_bytes(raw)
        lab_entries.append(lab)

    manifest = {
        "schema_version": wire.MANIFEST_SCHEMA,
        "donor_id": donor,
        "generation": generation,
        "plan_sha256": plan_sha,
        "assays": sorted(assays, key=lambda a: a["assay_id"]),
        "files": sorted((entry for entry, _ in entries), key=lambda e: e["logical_path"]),
        "labs": sorted(lab_entries, key=lambda e: (e["assay_id"], e["local_path"])),
        "manifest_signed_tables": signed_tables,
        "manifest_signed_views": signed_views,
        "report_items_schema": report_schema,
        "report_layout_sha256": layout_sha,
        "changes_sha256": changes_sha,
        "withdrawal_epoch": len(withdrawn_generations or ()) if withdrawal_epoch is None else withdrawal_epoch,
        "applied_ledger_sha256": applied_ledger_sha256,
        "build_provenance": {
            "engine_commit": "3cd67528e0000000000000000000000000000000",
            "k_ref_sha256": "b" * 64,
        },
    }
    if cas:
        for entry, _ in entries:
            if entry["logical_path"].startswith("sources/"):
                entry["remote_path"] = wire.CAS_PREFIX + entry["compressed_sha256"]
    raw_manifest = wire.sign_envelope(manifest, domain=wire.MANIFEST_DOMAIN, key_id=key_id, private_key=seed)
    manifest_sha = sha(raw_manifest)
    prefix = f"g{generation}-{manifest_sha[:12]}"
    folder = donor_root / prefix
    for name, blob in (("manifest.json", raw_manifest), *((entry["remote_path"], blob) for entry, blob in entries)):
        path = (donor_root if wire.is_cas_remote_path(name) else folder) / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(blob)
    raw_current = sign_current(
        donor,
        control_seq=control_seq,
        active=(generation, manifest_sha),
        minimum_generation=minimum_generation,
        withdrawn_generations=withdrawn_generations,
        notices=notices,
        key_id=key_id,
        seed=seed,
    )
    (donor_root / "CURRENT.json").write_bytes(raw_current)
    return {
        "generation": generation,
        "plan_sha256": plan_sha,
        "db_sha256": sha(db_raw),
        "manifest_sha256": manifest_sha,
        "manifest_prefix": prefix,
        "raw_manifest": raw_manifest,
        "raw_current": raw_current,
        "manifest": manifest,
        "folder": folder,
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
    """Publish a `CURRENT.json` without an active generation, signed with the requested key."""
    if notices is None:
        text = "Prior generation withdrawn pending recompilation."
        notices = [{"notice_id": f"wd-{control_seq}", "severity": "withdrawn", "text": text}]
    raw_current = sign_current(
        donor,
        control_seq=control_seq,
        minimum_generation=minimum_generation,
        withdrawn_generations=withdrawn_generations,
        notices=notices,
        key_id=key_id,
        seed=seed,
    )
    (remote_root / donor).mkdir(parents=True, exist_ok=True)
    (remote_root / donor / "CURRENT.json").write_bytes(raw_current)
    return raw_current


@pytest.fixture(autouse=True)
def fast_disk(monkeypatch):
    """Skip only the slow macOS drive flush. Commands that a test starts as a process still do it."""
    monkeypatch.setattr(storage, "sync", lambda fd: os.fsync(fd))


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
