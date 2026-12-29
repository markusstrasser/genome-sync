"""Live, buffered reads over unified genome.duckdb across 1..N assays. No public connection or path-based reopen."""

from __future__ import annotations

import fcntl
import os
import re
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from pathlib import Path
from threading import Lock

import duckdb

from . import updates
from .activation import (
    DB,
    LEASE,
    bundle,
    claims_for,
    heads,
    integrity,
    open_store,
    participants,
    target,
)
from .journal import (
    assay_site_withdrawals,
    require_current,
    site_call_withdrawn,
)
from .native import verify_signed_tables
from .storage import (
    Refused,
    SnapshotStaleWithdrawn,
    check,
    decode,
    load,
    lock,
    private_copy,
    read,
    require,
)

MAX_ROWS = 100_000
MAX_RESULT_BYTES = 64 * 1024 * 1024
MAX_TEMP_DIRECTORY_SIZE = "2GB"
REQUIRED_DISABLED_OPTIMIZERS = frozenset({"statistics_propagation", "common_subplan"})
type _DuckDBConfig = dict[str, str | bool | int | float | list[str]]


class QueryRefused(Refused):
    """The SELECT failed. Both snapshot checks passed."""


class InvalidSQL(QueryRefused):
    """DuckDB rejected the submitted SELECT or its input values."""


class InternalReaderError(QueryRefused):
    """The reader failed while building or executing a query on a current snapshot."""


class Answer(list):
    """Buffered rows with the check and changes for this specific SELECT."""

    def __init__(self, rows, freshness):
        super().__init__(rows)
        self.freshness = freshness


def _row_count(value):
    # Count records inside ARRAY(SELECT ...) as well as outer rows.
    if isinstance(value, dict):
        return 1 + sum(_row_count(item) for item in value.values())
    if isinstance(value, (list, tuple)):
        return sum(_row_count(item) for item in value)
    return 0


class _Pin:
    """One lease in a single, atomically selected vector of active results."""

    def __init__(self, root, descriptor, name, resources):
        require(name in descriptor["active_results"], "unknown assay")
        self.assay_id = name
        self.record = descriptor["active_results"][name]
        self.folder = target(root, name, self.record)
        self.lease = resources.enter_context(
            lock(self.folder / LEASE, fcntl.LOCK_SH | fcntl.LOCK_NB)
        )
        self.catalogs = {}
        self.stamps = {}
        self.unsealed = {}
        self.context = None
        self.signed_tables: frozenset[str] = frozenset()

    def snapshot(self, store, descriptor, chain, private):
        # Query only the bytes hashed into our private read-only copies.
        private.mkdir()
        self.stamps[self.folder / DB] = (self.folder / DB).lstat()
        receipt, self.manifest = integrity(
            self.folder, self.record, store.donor, chain, spool=private,
        )
        self.claims = receipt["withdrawals"]
        base = self.record["local_path"]
        index = f"{base}/agent_index.json"
        if index in descriptor["files"]:
            body = decode(read(store.root / index, descriptor["files"][index]["sha256"]))
            self.context = body.get("context")
            # validate_assets binds this exact inventory to the release and journal.
            for i, name in enumerate(body["tables"]):
                path = private / f"table-{i}.parquet"
                self.copy(store, descriptor, f"unsealed/{name}.parquet", path)
                self.unsealed[name] = path

    def copy(self, store, descriptor, name, dest):
        """Pin an optional unsealed parquet beside the signed install."""
        key = f"{self.record['local_path']}/{name}"
        require(key in descriptor["files"], "unsealed table unavailable")
        pin = descriptor["files"][key]
        path = store.root / key
        stamp = path.lstat()
        private_copy(path, dest, pin["sha256"])
        require(dest.stat().st_size == pin["size"], "unsealed file size mismatch")
        self.stamps.setdefault(path, stamp)
        self.catalogs[name] = path, pin["sha256"], pin["size"]

    def validate_identity(self, db, alias, sample):
        # Missing alignment evidence permits a separate callset comparison.
        # A reported swap or a withdrawn identity control always vetoes it.
        require(
            sample.get("ploidy_basis") and sample["ploidy_basis"] != "sample_swap",
            "missing identity basis or sample swap",
        )
        try:
            wd_cols = {
                name
                for name, in db.execute(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_catalog = ? AND table_schema = 'main' AND table_name = '_internal_withdrawals'",
                    [alias],
                ).fetchall()
            }
            if {"claim_id", "is_withdrawn"} <= wd_cols:
                rows = db.execute(f"""
                    SELECT raw.claim_id,
                           CASE WHEN blocked.claim_id IS NOT NULL OR raw.is_withdrawn
                                THEN 'refused' ELSE raw.status END AS status,
                           coalesce(blocked.reason, raw.reason) AS reason,
                           CASE WHEN blocked.claim_id IS NOT NULL OR raw.is_withdrawn
                                THEN NULL ELSE raw.payload_json END AS payload_json,
                           (raw.is_withdrawn OR coalesce(blocked.is_withdrawn, false)) AS is_withdrawn
                    FROM {alias}.main._internal_claims raw
                    LEFT JOIN {alias}.main._internal_withdrawals blocked USING (claim_id)
                    WHERE starts_with(raw.claim_id, 'controls.fingerprint/')
                       OR coalesce(blocked.reason, raw.reason) = 'sample_swap'
                    LIMIT 2
                """).fetchall()
            else:
                rows = db.execute(f"""
                    SELECT claim_id, status, reason, payload_json, is_withdrawn
                    FROM {alias}.main._internal_claims
                    WHERE starts_with(claim_id, 'controls.fingerprint/') OR reason = 'sample_swap'
                    LIMIT 2
                """).fetchall()
        except duckdb.Error:
            raise Refused("missing signed identity control") from None
        key = "controls.fingerprint/" + self.manifest["sample_id"]
        require(
            rows == [(key, "value", None, "true", False)]
            or rows == [(key, "refused", "controls/identity_unverified", None, False)],
            "signed identity control missing, withdrawn or inconsistent",
        )

    def validate_database(self, db, alias, *, multi=False):
        """Verify signed-table digests, evidence_tier boundaries, and optional primary_sample binding."""
        self.signed_tables = verify_signed_tables(self.manifest, db, catalog=alias)
        has_sample = db.execute(
            "SELECT EXISTS (FROM information_schema.tables "
            "WHERE table_catalog = ? AND table_schema = 'main' AND table_name = 'primary_sample')",
            [alias],
        ).fetchone()[0]
        if not has_sample:
            require(not multi, "invalid catalog sample")
            return
        try:
            cursor = db.execute(f"SELECT * FROM {alias}.main.primary_sample")
            columns = [column[0] for column in cursor.description]
            rows = cursor.fetchall()
        except duckdb.Error:
            raise Refused("invalid catalog sample") from None
        require(len(rows) >= 1, "invalid catalog sample count")
        if "assay_id" in columns:
            by_assay = {}
            for raw_row in rows:
                sample = dict(zip(columns, raw_row, strict=True))
                aid = sample.get("assay_id")
                require(aid in self.manifest["assays"] and aid not in by_assay, "catalog sample mismatch")
                binding = self.manifest["assays"][aid]
                require(
                    sample.get("sample_id") == self.manifest["sample_id"]
                    and sample.get("lineage")
                    and (
                        (not multi and "source_sha256" not in sample)
                        or sample.get("source_sha256") == binding["calls_sha256"]
                    ),
                    "catalog sample mismatch",
                )
                by_assay[aid] = sample
            require(self.assay_id in by_assay, "catalog sample mismatch")
            sample = by_assay[self.assay_id]
        else:
            require(len(rows) == 1, "invalid catalog sample count")
            sample = dict(zip(columns, rows[0], strict=True))
            binding = self.manifest["assays"][self.assay_id]
            require(
                sample.get("sample_id") == self.manifest["sample_id"]
                and sample.get("lineage")
                and (
                    (not multi and "source_sha256" not in sample)
                    or sample.get("source_sha256") == binding["calls_sha256"]
                ),
                "catalog sample mismatch",
            )
        if multi:
            self.validate_identity(db, alias, sample)

    def check_files(self, store, chain, *, verify_files=True):
        require(
            not self.lease.closed
            and os.path.samestat(
                os.fstat(self.lease.fileno()), (self.folder / LEASE).lstat()
            ),
            "lost lease",
        )
        if verify_files:
            integrity(self.folder, self.record, store.donor, chain)
            for extra in self.catalogs.values():
                check(*extra)
        for path, stamp in self.stamps.items():
            now = path.lstat()
            require(os.path.samestat(stamp, now) and stamp.st_mtime_ns == now.st_mtime_ns,
                    f"snapshot file changed: {path.name}")


_CONFIG: dict[str, str] = {
    # DuckDB 2.0.1 can take sum(x) >= 1 behind a LEFT JOIN for false (duckdb#29456) and return one half of a UNION twice
    # (duckdb#30706), both without an error. Switching off these two steps avoids it.
    "disabled_optimizers": "statistics_propagation,common_subplan",
    "threads": "2",
    "memory_limit": "3GB",
    "python_enable_replacements": "false",
    "autoload_known_extensions": "false",
    "autoinstall_known_extensions": "false",
    "allow_unsigned_extensions": "false",
    "allow_community_extensions": "false",
}


def _duckdb_config(temp_root: Path) -> _DuckDBConfig:
    """Bind DuckDB spill storage to a private 0700 directory with a fixed cap."""
    spill = temp_root / "spill"
    spill.mkdir(mode=0o700, exist_ok=True)
    os.chmod(spill, 0o700)
    return {
        **_CONFIG,
        "temp_directory": str(spill),
        "max_temp_directory_size": MAX_TEMP_DIRECTORY_SIZE,
    }


def _verify_optimizer_guard(db) -> None:
    """Assert DuckDB disabled_optimizers includes both required bug guards on every read connection."""
    disabled = db.execute("SELECT current_setting('disabled_optimizers')").fetchone()[0]
    active = {part.strip() for part in str(disabled).split(",") if part.strip()}
    require(REQUIRED_DISABLED_OPTIMIZERS <= active, "missing DuckDB optimizer guard")


@contextmanager
def _connect_readonly(path: Path):
    """Open one read-only DuckDB file with isolated spill storage, locked config, and optimizer guard."""
    with tempfile.TemporaryDirectory() as tmp:
        private = Path(tmp).resolve()
        with duckdb.connect(str(path), read_only=True, config=_duckdb_config(private)) as db:
            db.execute("SET enable_external_access=false")
            db.execute("SET lock_configuration=true")
            _verify_optimizer_guard(db)
            yield db


def _session_db(private, unsealed):
    """Keep the memory.* namespace while paging large evidence tables from disk."""
    from .dossiers import load_unsealed

    config = _duckdb_config(private)
    if not unsealed:
        return duckdb.connect(config=config)
    path = str(private / "memory.duckdb")
    with duckdb.connect(path, config=config) as staging:
        for schema, files, manifest in unsealed:
            load_unsealed(staging, schema, files, manifest)
    return duckdb.connect(path, read_only=True, config=config)


def _each_assay(items, operation):
    # Independent file hashes can overlap. Join workers, including on
    # failure, before using DuckDB, rechecking the journal or releasing leases.
    if len(items) == 1:
        operation(next(iter(items)))
    else:
        with ThreadPoolExecutor(max_workers=min(4, len(items))) as pool:
            list(pool.map(operation, items))


class _Snapshot:
    def __init__(self, destination, assays, *, hifi_assay=None, hifi_windows=None, hifi_genes=False, hifi_tables=False):
        require(type(hifi_genes) is bool, "hifi_genes requires a boolean")
        require(type(hifi_tables) is bool, "hifi_tables requires a boolean")
        require(isinstance(assays, dict) and len(assays) >= 1, "at least one assay is required")
        require(len(set(assays.values())) == len(assays), "assays must be distinct")
        self._resources = ExitStack()
        self._lab_files = []
        try:
            self._open(destination, assays, hifi_assay=hifi_assay)
            if hifi_windows is not None or hifi_genes or hifi_tables:
                from .hifi_lab import install

                lab_pin, lab_assay_id = self._resolve_hifi_pin(hifi_assay)
                self._lab_files, hifi_windows = install(
                    self._db, self._store.root, self._descriptor, lab_pin,
                    hifi_windows, MAX_ROWS, MAX_RESULT_BYTES,
                    genes=hifi_genes, tables=hifi_tables, assay_id=lab_assay_id,
                )
                if len(assays) >= 2 and hifi_windows is not None:
                    sr_alias = self._resolve_sr_alias()
                    if sr_alias is not None:
                        from .paired_repeats import install as install_repeats
                        install_repeats(self._db, sr_alias=sr_alias)
            # Files were just verified into private copies during _open / hifi_lab.install;
            # still verify leases, journal/withdrawal currency, report, and selector before returning.
            self._check(verify_files=False)
            self._settings = (self._store.root, assays, hifi_assay, hifi_windows, hifi_genes, hifi_tables)
        except BaseException:
            self.close()
            raise

    def _resolve_hifi_pin(self, hifi_assay):
        if hifi_assay is not None:
            if hifi_assay in self._pins:
                return self._pins[hifi_assay], hifi_assay
            for pin in self._pins.values():
                binding = pin.manifest["assays"].get(hifi_assay)
                if binding and binding["platform"] == "pacbio_hifi":
                    return pin, hifi_assay
            raise Refused("unknown HiFi assay")
        if "hifi" in self._assays:
            name = self._assays["hifi"]
            return self._pins[name], name
        candidates = []
        for pin in self._pins.values():
            binding = pin.manifest["assays"].get(pin.assay_id)
            if binding and binding["platform"] == "pacbio_hifi":
                candidates.append((pin, pin.assay_id))
        if len(candidates) == 1:
            return candidates[0]
        if not candidates and len(self._pins) == 1:
            pin = next(iter(self._pins.values()))
            hifis = [aid for aid, b in pin.manifest["assays"].items() if b["platform"] == "pacbio_hifi"]
            if len(hifis) == 1:
                return pin, hifis[0]
        raise Refused("specify hifi_assay when multiple or no HiFi assays are open")

    def _resolve_sr_alias(self):
        if "sr" in self._assays:
            return "sr"
        for alias, name in self._assays.items():
            binding = self._pins[name].manifest["assays"].get(name)
            if binding and binding["platform"] == "illumina_sr":
                return alias
        return None

    def _open(self, destination, assays, *, hifi_assay=None):
        self._store = store = open_store(destination)
        self._assays = dict(assays)
        with store.visibility():
            self._chain = chain = store.replay()
            require_current(chain[next(reversed(chain))], assays.values())
            self._descriptor = heads(store, chain)
            self._pins = {
                name: _Pin(store.root, self._descriptor, name, self._resources)
                for name in assays.values()
            }

        private = Path(self._resources.enter_context(tempfile.TemporaryDirectory())).resolve()

        def capture(alias):
            self._pins[assays[alias]].snapshot(store, self._descriptor, chain, private / alias)

        _each_assay(assays, capture)

        self._marked = {}
        self._open_attached(private, assays, hifi_assay=hifi_assay)

    def _open_attached(self, private, assays, *, hifi_assay=None):
        from .dossiers import install
        from .joint_evidence import install_joint_views
        from .pair_identity import verify_pair
        from .paired_context import install_views

        multi = len(assays) > 1
        manifests = {alias: self._pins[name].manifest for alias, name in assays.items()}
        platforms = {
            alias: self._pins[name].manifest["assays"][name]["platform"]
            for alias, name in assays.items()
        }
        attachments = {}
        staging = []
        unsealed_by_alias = {}
        for alias, name in assays.items():
            pin = self._pins[name]
            require(name in pin.manifest["assays"], "assay missing from delivery manifest")
            if multi and alias == "sr":
                require(platforms[alias] == "illumina_sr", "wrong assay platform for sr")
            elif multi and alias == "hifi":
                require(platforms[alias] == "pacbio_hifi", "wrong assay platform for hifi")
            unsealed = "unsealed" if not multi else f"{alias}_unsealed"
            attachments[alias] = private / alias / DB
            if pin.unsealed:
                staging.append((unsealed, pin.unsealed, pin.manifest))
            unsealed_by_alias[alias] = unsealed

        # Only fixed aliases and private, authenticated paths reach ATTACH.
        # Lock the connection and verify the optimizer guard before resolving views or SQL.
        db = self._db = self._resources.enter_context(_session_db(private, staging))
        for alias, path in attachments.items():
            db.execute(f"ATTACH ? AS {alias} (TYPE DUCKDB, READ_ONLY)", [str(path)])
        db.execute("SET enable_external_access=false")
        db.execute("SET lock_configuration=true")
        _verify_optimizer_guard(db)

        sources = {}
        contexts = {}
        withdrawn_sites = {}
        withdrawn_by_id = {}
        known_ids = frozenset(self._chain[next(reversed(self._chain))]["streams"])
        for alias, name in assays.items():
            pin = self._pins[name]
            pin.validate_database(db, alias, multi=multi)
            self._load_caveats(name, f"{alias}.main")
            arm = name if (multi and alias not in ("sr", "hifi")) else (alias if multi else name)
            sources[arm] = (alias, unsealed_by_alias[alias], pin.signed_tables)
            contexts[arm] = pin.context
            per_assay = assay_site_withdrawals(pin.claims, pin.manifest["assays"], known_assay_ids=known_ids)
            wd_keys = per_assay.get(name, frozenset())
            withdrawn_sites[arm] = wd_keys
            withdrawn_by_id[name] = wd_keys

        if multi:
            verify_pair(db, manifests, assays)
            install_joint_views(db, assays, platforms, withdrawn_sites=withdrawn_by_id)
            explicit_hifi_alias = next((al for al, nm in assays.items() if nm == hifi_assay), None) if hifi_assay else None
            install_views(
                db, assays, platforms, hifi_alias=explicit_hifi_alias, withdrawn_sites=withdrawn_by_id,
            )
        else:
            (only_alias,) = assays
            db.execute(f"USE {only_alias}")
        try:
            install(db, sources, contexts, withdrawn_sites=withdrawn_sites)
        except (Refused, OSError, duckdb.IOException):
            raise
        except Exception:  # noqa: BLE001 — sanitize errors in reader-generated SQL after rechecking the pins.
            self._check()
            raise InternalReaderError("macro installation failed") from None

    def _load_caveats(self, assay, schema):
        try:
            rows = self._db.execute(f"SELECT claim_id, caveat FROM {schema}.claims WHERE caveat IS NOT NULL").fetchall()
        except duckdb.Error:
            raise Refused("missing signed caveats") from None
        for claim_id, caveat in rows:
            self._marked.setdefault(claim_id, []).append({"assay": assay, "claim_id": claim_id, "caveat": caveat})

    def _caveats(self, sql, parameters, rows):
        """The signed caveat of every marked claim that the query or its rows name."""
        if not self._marked:
            return []
        ids = "|".join(map(re.escape, sorted(self._marked, key=len, reverse=True)))
        pattern = re.compile(rf"(?<![\w/])(?:{ids})(?![\w/])")
        named = {match[0] for value in (sql, parameters, *rows) for match in pattern.finditer(str(value))}
        found = [item for claim_id in sorted(named) for item in self._marked[claim_id]]
        columns = {name.casefold() for name in rows[0]} if rows else set()
        if len(self._pins) > 1:
            complete = {"sr_caveat", "hifi_caveat"} <= columns or {"assay_id", "claim_id", "caveat"} <= columns
        else:
            complete = {"claim_id", "caveat"} <= columns
        possible = re.search(
            r"\b(claims|_internal_claims|_joined|clinical_findings|assessed_scope|"
            r"pair_site_calls|assay_site_calls|site_call_conflicts|hifi_zygosity|payload_json|"
            r"gene_dossier|medication_dossier|coverage_at|_dossier|_coverage|query_table|query)\b",
            sql,
            re.IGNORECASE,
        )
        if rows and (named or possible) and not complete:
            found.append({
                "assay": None,
                "claim_id": None,
                "caveat": (
                    "This query did not select the standard caveat columns. "
                    "Check claim_id and caveat for each assay before quoting a dose."
                ),
            })
        return found

    def _check(self, *, mode=None, deliver=None, emit=None, verify_files=True):
        # A refresh can replace files before the new selector appears. Check
        # the journal even on file failure so a concurrent withdrawal wins.
        failure = None
        try:
            _each_assay(
                self._pins.values(),
                lambda pin: pin.check_files(self._store, self._chain, verify_files=verify_files),
            )
            if verify_files:
                for lab_file in self._lab_files:
                    check(*lab_file)
        except (Refused, OSError) as exc:
            failure = exc
        with self._store.visibility(exclusive=deliver is not None):
            chain = self._store.replay()
            require(self._descriptor["journal_sha256"] in chain, "lost pin anchor")
            state = chain[next(reversed(chain))]
            for pin in self._pins.values():
                participants(pin.manifest, self._descriptor["active_results"], state)
                if claims_for(state, pin.manifest["sample_id"]) != pin.claims:
                    raise SnapshotStaleWithdrawn("withdrawn pin")
            current = heads(self._store, chain, verify_report=True)
            for name, pin in self._pins.items():
                if current["active_results"].get(name) != pin.record:
                    raise SnapshotStaleWithdrawn("multi-assay install changed" if len(self._pins) > 1 else "install changed")
            if self._lab_files and current != self._descriptor:
                raise SnapshotStaleWithdrawn("HiFi lab selector changed")
            if failure is not None:
                raise failure
            if mode is not None:
                result = updates.status(self._store, chain, mode, current, deliver=deliver,
                                        emit=emit, answered=getattr(self, "_answered", None))
                if deliver is not None:
                    self._answered = next(reversed(chain))
                    return result
                self._checked_at = result
            return current

    def _select(self, sql, parameters):
        statements = self._db.extract_statements(sql)
        require(
            len(statements) == 1 and statements[0].type.name == "SELECT",
            "only a single SELECT is supported",
        )
        result = self._db.execute(statements[0], parameters)
        names = [column[0] for column in result.description]
        require(len(set(names)) == len(names), "alias duplicate SELECT columns")
        rows = []
        remaining_rows, remaining_bytes = MAX_ROWS, MAX_RESULT_BYTES
        while (values := result.fetchone()) is not None:
            row = dict(zip(names, values, strict=True))
            remaining_rows -= _row_count(row)
            require(remaining_rows >= 0, "SELECT row limit exceeded")
            remaining_bytes -= len(repr(row).encode("utf-8"))
            require(remaining_bytes >= 0, "SELECT byte limit exceeded")
            rows.append(row)
        return rows

    def close(self):
        self._resources.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


class _Reader(_Snapshot):
    def __init__(self, destination, assays, **kwargs):
        self._busy = Lock()
        try:
            super().__init__(destination, assays, **kwargs)
        except SnapshotStaleWithdrawn:
            # A withdrawal can precede its replacement. Local verify stays offline.
            if updates.refresh(self._store, self._assays.values()) != "current":
                raise
            super().__init__(destination, assays, **kwargs)
        self._answered = next(reversed(self._chain))

    def query(self, sql, parameters=None):
        return self._query(sql, parameters, Answer)

    def site_call_withdrawn(self, assay_id: str, site_key: str, revision_id: str | None = None) -> bool:
        """Check whether `site_key` on `assay_id` is withdrawn under the active ledger (expanding SR/HIFI scopes)."""
        self._check(mode=updates.refresh(self._store, self._pins))
        known_ids = frozenset(self._chain[next(reversed(self._chain))]["streams"])
        pin = self._pins.get(assay_id)
        if pin is None:
            pin = next((p for p in self._pins.values() if assay_id in p.manifest["assays"]), None)
        require(pin is not None, f"unknown assay {assay_id!r}")
        return site_call_withdrawn(
            pin.claims, pin.manifest["assays"], assay_id, site_key, revision_id=revision_id, known_assay_ids=known_ids,
        )

    def row_withdrawn(self, site_key: str, source_assays, revision_by_assay=None) -> bool:
        """Check whether ANY contributing assay of a cross-assay row is withdrawn under its own ledger."""
        self._check(mode=updates.refresh(self._store, self._pins))
        contributing = tuple(source_assays)
        require(len(contributing) > 0, "empty source_assays")
        known_ids = frozenset(self._chain[next(reversed(self._chain))]["streams"])
        revs = revision_by_assay or {}
        for aid in contributing:
            pin = self._pins.get(aid)
            if pin is None:
                pin = next((p for p in self._pins.values() if aid in p.manifest["assays"]), None)
            require(pin is not None, f"unknown assay {aid!r}")
            if site_call_withdrawn(
                pin.claims,
                pin.manifest["assays"],
                aid,
                site_key,
                revision_id=revs.get(aid),
                known_assay_ids=known_ids,
            ):
                return True
        return False

    def _query(self, sql, parameters, deliver, *, emit=None):
        if not self._busy.acquire(blocking=False):
            raise QueryRefused("query already in progress")
        try:
            return self._run(sql, parameters, deliver, emit=emit)
        finally:
            self._busy.release()

    def _run(self, sql, parameters, deliver, *, emit=None):
        require(all(not p.lease.closed for p in self._pins.values()), "lost lease")
        mode = updates.refresh(self._store, self._pins)
        with self._store.visibility():
            latest = load(self._store.selector)
        reloaded = (
            (self._lab_files and latest != self._descriptor)
            or any(latest["active_results"].get(k) != p.record for k, p in self._pins.items())
        )
        if reloaded:
            root, assays, hifi_assay, hifi_windows, hifi_genes, hifi_tables = self._settings
            updated = _Snapshot(
                root, assays, hifi_assay=hifi_assay, hifi_windows=hifi_windows,
                hifi_genes=hifi_genes, hifi_tables=hifi_tables,
            )
            self.close()
            self.__dict__.update(vars(updated))
        self._check(mode=mode, verify_files=not reloaded)
        failure = None
        try:
            rows = self._select(sql, parameters)
        except (duckdb.ParserException, duckdb.BinderException, duckdb.CatalogException):
            failure = InvalidSQL("invalid SQL (syntax, table, or column error)")
        except (duckdb.ConversionException, duckdb.InvalidInputException, duckdb.OutOfRangeException):
            failure = InvalidSQL("invalid SQL (value or range error)")
        except Refused as exc:
            failure = QueryRefused(str(exc))
        except (OSError, duckdb.IOException):
            failure = QueryRefused("SELECT failed")
        except Exception:  # noqa: BLE001 — DuckDB can include result values and paths in SQL errors.
            failure = InternalReaderError("SELECT failed")
        # Leave the exception handler before checking currency. A withdrawal
        # must take priority without chaining any SQL exception to its traceback.
        if failure is None:
            caveats = self._caveats(sql, parameters, rows)
            pins = {name: pin.manifest["database"]["sha256"] for name, pin in self._pins.items()}
            return self._check(
                mode=mode,
                deliver=lambda info: deliver(rows, dict(info, caveats=caveats, database_sha256=pins)),
                emit=emit,
            )
        self._check(mode=mode)
        raise failure


class Reader(_Reader):
    """Pin one assay or N distinct assays over unified genome.duckdb. Return rows only after checking again."""

    def __init__(self, destination, assay, *, hifi_assay=None, hifi_windows=None, hifi_genes=False, hifi_tables=False):
        if isinstance(assay, str):
            assays = {"genome": assay}
        else:
            ordered = tuple(assay)
            require(len(ordered) >= 1 and all(isinstance(name, str) and name.strip() for name in ordered),
                    "assays must be nonempty strings")
            require(len(set(ordered)) == len(ordered), "assays must be distinct")
            assays = {"genome": ordered[0]} if len(ordered) == 1 else {f"a{i}": name for i, name in enumerate(ordered)}
        super().__init__(
            destination, assays, hifi_assay=hifi_assay, hifi_windows=hifi_windows,
            hifi_genes=hifi_genes, hifi_tables=hifi_tables,
        )


# The donor view uses the same leases, refresh path and SELECT boundary as Reader.
DonorView = Reader


class PairedReader(_Reader):
    """Query two current, fingerprint-matched unified genome.duckdb releases."""

    def __init__(self, destination, *, sr, hifi, hifi_windows=None, hifi_genes=False, hifi_tables=False):
        require(sr != hifi, "paired reader requires distinct assays")
        super().__init__(
            destination, {"sr": sr, "hifi": hifi}, hifi_assay=hifi,
            hifi_windows=hifi_windows, hifi_genes=hifi_genes, hifi_tables=hifi_tables,
        )


def verify(destination, assay):
    """Check the installed files, signed tables, recorded withdrawals and any update already seen."""
    with _Snapshot(destination, {"genome": assay}) as reader:
        bundle(reader._store.root, reader._descriptor, assay)
        require(
            reader._check(mode="offline") == reader._descriptor,
            "selector changed during verification",
        )
        print(updates.notice("offline", reader._checked_at), file=sys.stderr)
        if any(key.startswith("labs/") for group in ("files", "unavailable_files") for key in reader._descriptor[group]):
            print("Only the results were checked. genome-sync sync --only lab checks and restores the lab files.", file=sys.stderr)
        return reader._pins[assay].record["identity"]
