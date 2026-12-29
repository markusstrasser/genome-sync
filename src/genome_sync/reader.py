"""Live, buffered reads. No public connection, cursors, or path-based reopen."""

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
    combined,
    heads,
    integrity,
    open_store,
    participants,
    target,
)
from .journal import require_current
from .storage import (
    COMBINED,
    Refused,
    SnapshotStaleWithdrawn,
    check,
    decode,
    hexdigest,
    load,
    lock,
    private_copy,
    read,
    require,
)

CATALOG = "donor.duckdb"
MAX_ROWS = 100_000
MAX_RESULT_BYTES = 64 * 1024 * 1024
MAX_TEMP_DIRECTORY_SIZE = "2GB"
type _DuckDBConfig = dict[str, str | bool | int | float | list[str]]


class QueryRefused(Refused):
    """The SELECT failed. Both snapshot checks passed."""


class InvalidSQL(QueryRefused):
    """DuckDB rejected the submitted SELECT or its input values."""


class InternalReaderError(QueryRefused):
    """The reader failed while building or executing a query on a current snapshot."""


class NotCombined(SnapshotStaleWithdrawn):
    """No single report speaks for both assays. The query CLI may show this text."""

    def __init__(self, why):
        super().__init__(f"{why} Ask each assay by its ID.")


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
        self.record = descriptor["active_results"][name]
        self.folder = target(root, name, self.record)
        self.lease = resources.enter_context(
            lock(self.folder / LEASE, fcntl.LOCK_SH | fcntl.LOCK_NB)
        )
        self.catalogs = {}
        self.catalog_error = None
        self.stamps = {}
        self.unsealed = {}
        self.context = None

    def snapshot(self, store, descriptor, chain, private, *, require_catalog):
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
        if require_catalog:
            self.copy(store, descriptor, CATALOG, private / CATALOG)
        else:
            # Validate optional evidence in isolation. A rejected database
            # must never enter the namespace of a signed answers session.
            try:
                self.copy(store, descriptor, CATALOG, private / CATALOG)
                with _connect_readonly(private / CATALOG) as db:
                    self.validate_catalog(db, None)
            except Refused as exc:
                self.catalog_error = str(exc)
            except (FileNotFoundError, duckdb.Error):
                self.catalog_error = "unsigned catalog unavailable"
            if self.catalog_error and CATALOG in self.catalogs:
                path, _, _ = self.catalogs.pop(CATALOG)
                del self.stamps[path]

    def copy(self, store, descriptor, name, target):
        """A database beside the signed install. Every check of this pin compares the original again."""
        key = f"{self.record['local_path']}/{name}"
        require(key in descriptor["files"], "unsigned catalog unavailable")
        pin = descriptor["files"][key]
        path = store.root / key
        stamp = path.lstat()
        private_copy(path, target, pin["sha256"])
        require(target.stat().st_size == pin["size"], "catalog size mismatch")
        self.stamps.setdefault(path, stamp)
        self.catalogs[name] = path, pin["sha256"], pin["size"]

    def validate_identity(self, db, alias, sample):
        # Missing alignment evidence permits a separate callset comparison.
        # A reported swap or a withdrawn identity control always vetoes it.
        require(sample.get("ploidy_basis") and sample["ploidy_basis"] != "sample_swap",
                "missing identity basis or sample swap")
        try:
            rows = db.execute(f"""
                SELECT claim_id, status, reason, payload_json, is_withdrawn
                FROM {alias}_answers.main.claims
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

    def validate_catalog(self, db, alias):
        prefix = f"{alias or 'donor'}.main"
        try:
            cursor = db.execute(f"SELECT * FROM {prefix}.primary_sample LIMIT 2")
            columns = [column[0] for column in cursor.description]
            rows = cursor.fetchall()
        except duckdb.Error:
            raise Refused("invalid catalog sample") from None
        require(len(rows) == 1, "invalid catalog sample count")
        sample = dict(zip(columns, rows[0], strict=True))
        binding = self.manifest["assay_bindings"][self.manifest["primary_assay"]]
        require(
            sample.get("sample_id") == self.manifest["sample_id"]
            and sample.get("lineage")
            and (
                (not alias and "source_sha256" not in sample)
                or sample.get("source_sha256") == binding["calls_sha256"]
            ),
            "catalog sample mismatch",
        )
        if alias:
            self.validate_identity(db, alias, sample)
        # Rebuilt catalogs must also bind the compiler's corrected store.
        corrected = self.claims["entries"] or self.claims["corrections"]
        provenance = db.execute("""
            SELECT EXISTS (FROM information_schema.tables WHERE table_catalog=?
                           AND table_schema='main' AND table_name='catalog_provenance')
        """, [alias or "donor"]).fetchone()[0]
        if not (alias or corrected or provenance):
            return
        install = self.manifest["e_kernel"]["install"]
        pins = {"k_ref_sha256": install["k_ref_digest"], "journal_sha256": install["journal_sha256"]}
        if alias or (provenance and isinstance(self.context, dict) and "manifest_sha256" in self.context):
            if not isinstance(self.context, dict):
                raise Refused("native catalog context required")
            pins["manifest_sha256"] = hexdigest(self.context.get("manifest_sha256"))
        if corrected:
            pins["store_sha256"] = install["store_digest"]
        try:
            actual = db.execute(
                f"SELECT {', '.join(pins)} FROM {prefix}.catalog_provenance LIMIT 2"
            ).fetchall()
        except duckdb.Error:
            raise SnapshotStaleWithdrawn("missing catalog rebuild") from None
        if "source_sha256" not in sample or actual != [tuple(pins.values())]:
            raise SnapshotStaleWithdrawn("stale catalog rebuild")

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
            for catalog in self.catalogs.values():
                check(*catalog)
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


@contextmanager
def _connect_readonly(path: Path):
    """Open one read-only DuckDB file with isolated spill storage and locked config."""
    with tempfile.TemporaryDirectory() as tmp:
        private = Path(tmp).resolve()
        with duckdb.connect(str(path), read_only=True, config=_duckdb_config(private)) as db:
            db.execute("SET enable_external_access=false")
            db.execute("SET lock_configuration=true")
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
    # Independent file hashes can overlap. Join both workers, including on
    # failure, before using DuckDB, rechecking the journal or releasing leases.
    if len(items) == 1:
        operation(next(iter(items)))
    else:
        with ThreadPoolExecutor(max_workers=2) as pool:
            list(pool.map(operation, items))


class _Snapshot:
    def __init__(self, destination, assays, database, hifi_windows=None, hifi_genes=False, hifi_tables=False):
        require(type(hifi_genes) is bool, "hifi_genes requires a boolean")
        require(type(hifi_tables) is bool, "hifi_tables requires a boolean")
        self._resources = ExitStack()
        self._lab_files = []
        try:
            self._open(destination, assays, database)
            if hifi_windows is not None or hifi_genes or hifi_tables:
                from .hifi_lab import install
                self._lab_files, hifi_windows = install(
                    self._db, self._store.root, self._descriptor, self._pins[assays["hifi"]],
                    hifi_windows, MAX_ROWS, MAX_RESULT_BYTES, genes=hifi_genes, tables=hifi_tables,
                )
                if len(assays) == 2 and hifi_windows is not None:
                    from .paired_repeats import install as install_repeats
                    install_repeats(self._db)
            # Files were just verified into private copies during _open / hifi_lab.install;
            # still verify leases, journal/withdrawal currency, report, and selector before returning.
            self._check(verify_files=False)
            self._settings = (self._store.root, assays, database, hifi_windows, hifi_genes, hifi_tables)
        except BaseException:
            self.close()
            raise

    def _open(self, destination, assays, database):
        self._store = store = open_store(destination)
        self._assays = assays
        self._combined = database == COMBINED
        with store.visibility():
            self._chain = chain = store.replay()
            if self._combined:
                # An update can name other releases. So look the two assays up at every opening.
                both, why = combined(store.root, load(store.selector))
                self._assays = assays = both or {}
                if not both:
                    raise NotCombined(why or "This folder has no report of both assays.")
            elif len(assays) == 2:
                # A paired session can also read the unique report naming this exact pair.
                self._combined = combined(store.root, load(store.selector))[0] == assays
            require_current(chain[next(reversed(chain))], assays.values())
            self._descriptor = heads(store, chain)
            self._pins = {
                name: _Pin(store.root, self._descriptor, name, self._resources)
                for name in assays.values()
            }

        private = Path(self._resources.enter_context(tempfile.TemporaryDirectory())).resolve()

        def capture(alias):
            self._pins[assays[alias]].snapshot(
                store, self._descriptor, chain, private / alias,
                require_catalog=database == CATALOG or alias != "single",
            )

        _each_assay(assays, capture)

        self._marked = {}
        self._open_attached(private, assays, database)

    def _open_attached(self, private, assays, database):
        from .dossiers import install
        from .joint_evidence import install_joint_views
        from .pair_identity import verify_pair
        from .paired_context import install_views

        manifests = {alias: self._pins[name].manifest for alias, name in assays.items()}
        sources = {}
        attachments = {}
        staging = []
        for alias, name in assays.items():
            pin = self._pins[name]
            single = alias == "single"
            if not single:
                mode = pin.manifest["primary_assay"]
                binding = pin.manifest["assay_bindings"][mode]
                require(mode == alias.upper() and binding["assay_id"] == name, "wrong primary assay")
            answers = "answers" if single else f"{alias}_answers"
            donor = "donor" if single else alias
            unsealed = "unsealed" if single else f"{alias}_unsealed"
            attachments[answers] = private / alias / DB
            if CATALOG in pin.catalogs:
                attachments[donor] = private / alias / CATALOG
            if pin.unsealed:
                staging.append((unsealed, pin.unsealed, pin.manifest))
            sources[alias] = (answers, donor, unsealed)

        if self._combined:
            table = private / "combined.duckdb"
            self._pins[assays["hifi"]].copy(self._store, self._descriptor, f"{COMBINED}/{DB}", table)
            attachments[COMBINED] = table

        # Only fixed aliases and private, authenticated paths reach ATTACH.
        # Lock the connection before resolving any views or accepting SQL.
        db = self._db = self._resources.enter_context(_session_db(private, staging))
        for alias, path in attachments.items():
            db.execute(f"ATTACH ? AS {alias} (TYPE DUCKDB, READ_ONLY)", [str(path)])
        db.execute("SET enable_external_access=false")
        db.execute("SET lock_configuration=true")
        for alias, name in assays.items():
            answers, _, _ = sources[alias]
            if database != DB:
                self._pins[name].validate_catalog(db, None if alias == "single" else alias)
            self._load_caveats(name, f"{answers}.main")

        if database == COMBINED:
            # The signed report binds both releases. Only the exploratory
            # pair_* views additionally require an independent panel match.
            db.execute("USE combined")
        elif len(assays) == 2:
            verify_pair(db, manifests)
            install_joint_views(db)
            install_views(db)
        elif "single" in assays:
            db.execute("USE donor" if database == CATALOG else "USE answers")
        else:
            db.execute("USE hifi")
        try:
            install(db, sources, {alias: self._pins[name].context for alias, name in assays.items()},
                    catalog_error=self._pins[assays["single"]].catalog_error if database == DB else None)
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
        # A citation, an array parameter and a formatted dose can all embed
        # an ID next to punctuation. Don't match a prefix of a longer ALT.
        ids = "|".join(map(re.escape, sorted(self._marked, key=len, reverse=True)))
        pattern = re.compile(rf"(?<![\w/])(?:{ids})(?![\w/])")
        named = {match[0] for value in (sql, parameters, *rows) for match in pattern.finditer(str(value))}
        found = [item for claim_id in sorted(named) for item in self._marked[claim_id]]
        # A warning from one side of a join says nothing about the other.
        columns = {name.casefold() for name in rows[0]} if rows else set()
        complete = ({"sr_caveat", "hifi_caveat"} <= columns if len(self._pins) > 1
                    else {"claim_id", "caveat"} <= columns)
        possible = re.search(
            r"\b(claims|_internal_claims|_joined|clinical_findings|assessed_scope|"
            r"pair_site_calls|hifi_zygosity|payload_json|gene_dossier|medication_dossier|coverage_at|"
            r"_dossier|_coverage|query_table|query)\b",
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
                    raise SnapshotStaleWithdrawn("paired install changed" if len(self._pins) > 1 else "install changed")
            if self._combined:
                # Another assay can bring a second report while both pinned releases stay as they are.
                both, why = combined(self._store.root, current)
                if both != self._assays:
                    raise NotCombined(why or "The report of both assays changed.")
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
    def __init__(self, destination, assays, *args):
        self._busy = Lock()
        try:
            super().__init__(destination, assays, *args)
        except SnapshotStaleWithdrawn:
            # A withdrawal can precede its replacement. Local verify stays offline.
            if updates.refresh(self._store, self._assays.values()) != "current":
                raise
            super().__init__(destination, assays, *args)
        self._answered = next(reversed(self._chain))

    def query(self, sql, parameters=None):
        return self._query(sql, parameters, Answer)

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
            moved = len(self._pins) == 2 and (
                (combined(self._store.root, latest)[0] == self._assays) != self._combined
            )
        reloaded = (
            moved
            or (self._lab_files and latest != self._descriptor)
            or any(latest["active_results"].get(k) != p.record for k, p in self._pins.items())
        )
        if reloaded:
            # Recompute paired identity, attached views and any lab bindings together.
            updated = _Snapshot(*self._settings)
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
            pins = {name: pin.manifest["answers"]["sha256"] for name, pin in self._pins.items()}
            if self._combined:
                pin = self._pins[self._assays["hifi"]]
                pins[COMBINED] = pin.catalogs[f"{COMBINED}/{DB}"][1]
            return self._check(
                mode=mode,
                deliver=lambda info: deliver(rows, dict(info, caveats=caveats, answers_sha256=pins)),
                emit=emit,
            )
        self._check(mode=mode)
        raise failure


class Reader(_Reader):
    """Pin one assay, or both assays of the combined report. Return rows only after checking them again."""

    def __init__(self, destination, assay, *, database=DB, hifi_windows=None, hifi_genes=False, hifi_tables=False):
        require(database in (DB, CATALOG), "unknown database")
        if assay == COMBINED:
            require(database == DB and hifi_windows is None and not hifi_genes and not hifi_tables,
                    "ask a single assay for its catalog and lab records")
            super().__init__(destination, {}, COMBINED)
        elif hifi_windows is None and hifi_genes is False and hifi_tables is False:
            super().__init__(destination, {"single": assay}, database)
        else:
            require(database == CATALOG, "HiFi lab records require donor.duckdb")
            super().__init__(destination, {"hifi": assay}, CATALOG, hifi_windows, hifi_genes, hifi_tables)


# The donor view uses the same leases, refresh path and SELECT boundary as Reader.
DonorView = Reader


class PairedReader(_Reader):
    """Query two current, fingerprint-matched catalogs and their signed answers."""

    def __init__(self, destination, *, sr, hifi, hifi_windows=None, hifi_genes=False, hifi_tables=False):
        require(sr != hifi, "paired reader requires distinct assays")
        super().__init__(destination, {"sr": sr, "hifi": hifi}, CATALOG, hifi_windows, hifi_genes, hifi_tables)


def verify(destination, assay):
    """Check the installed files, the recorded withdrawals and any update already seen. The host is not asked."""
    with _Snapshot(destination, {"single": assay}, DB) as reader:
        bundle(reader._store.root, reader._descriptor, assay)
        require(
            reader._check(mode="offline") == reader._descriptor,
            "selector changed during verification",
        )
        print(updates.notice("offline", reader._checked_at), file=sys.stderr)
        if any(key.startswith("labs/") for group in ("files", "unavailable_files") for key in reader._descriptor[group]):
            print("Only the results were checked. genome-sync sync --only lab checks and restores the lab files.", file=sys.stderr)
        return reader._pins[assay].record["identity"]
