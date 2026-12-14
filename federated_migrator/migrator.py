"""FederatedTableMigrator 0.5: copy a federated SQL Server table into Delta.

    from federated_migrator import FederatedTableMigrator

    m = FederatedTableMigrator("main.bronze", "main.migration")
    result = m.migrate(
        "source_catalog.dbo.v_docs", key="id",
        payload="payload", source_hash="sha256_src", source_bytes="bytes_src",
        run_id="docs-2026-12",
    )
    print(result.summary())

SQL Server does three things and nothing else: one narrow pass (key and payload
length), one read of every range, and the SHA-256 of each payload it sends.
Everything else happens on Databricks, on data that has already arrived:

  plan     one narrow pass -> byte-balanced key ranges, every key recorded
  copy     one read per range, landed as it arrives
  verify   the stored bytes of every row are hashed and compared with the hash
           the source sent; rows, bytes and keys are compared with the plan
  repair   whatever differs is fixed by key: only the documents that failed are
           asked for again, never the range. A read that fails is tried again
           in halves, and what already landed is kept
  publish  only when every range is verified and the table still holds exactly
           what was verified. Its Merkle root goes on the table

Calling migrate() again with the same run_id resumes: the stored plan is
reused, verified ranges are skipped, a published run is left alone.
"""

from __future__ import annotations

import contextlib
import dataclasses
import datetime as _dt
import hashlib
import json
import logging
import random
import re
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Callable, Optional, Sequence

from . import merkle
from .flow import Aimd, SourceUnavailable
from .merkle import key_sums_sql, leaf_sql, row_sums_sql, sums_sql, top_sql
from .plan import Batch, cut_manifest, scan_source
from .sql import (ConfigError, check_key_type, fixed_offset_zone, in_list, is_timestamp, key_literal,
                  next_millisecond, parts, qi, qn, text)

log = logging.getLogger("federated_migrator")

LOG_SCHEMA = (
    "run_id STRING, tbl STRING, seq INT, event STRING, attempt INT, predicate STRING, lo STRING, "
    "hi STRING, exp_rows BIGINT, exp_bytes BIGINT, rows BIGINT, bytes BIGINT, bad BIGINT, "
    "digest_src STRING, digest_dbx STRING, secs DOUBLE, streams INT, detail STRING, ord BIGINT, ts TIMESTAMP, "
    "exp_max BIGINT, src_bytes BIGINT, held BIGINT, owner STRING, keys STRING, leaves STRING, merkle STRING"
)
LOG_COLUMNS = [c.split()[0] for c in LOG_SCHEMA.split(", ")]
QUARANTINE_SCHEMA = ("run_id STRING, tbl STRING, seq INT, k STRING, n BIGINT, bytes BIGINT, reason STRING, "
                     "status STRING, ord BIGINT, ts TIMESTAMP, keys STRING")
CONTROL_SCHEMA = "run_id STRING, max_streams INT, paused BOOLEAN, note STRING, ts TIMESTAMP"

# Errors that will fail the same way every time. Everything else is retried.
FATAL = ("permission_denied", "insufficient_permissions", "insufficient_privileges", "table_or_view_not_found",
         "unresolved_column", "unresolved_routine", "parse_syntax_error", "cannot resolve",
         "delta_failed_to_merge_fields", "schema mismatch", "login failed")
LINEAGE = (("_fm_range", "int"), ("_fm_loaded_at", "timestamp"))


class IntegrityError(RuntimeError):
    """Stored bytes do not hash to the SHA-256 the source sent, even after the
    documents concerned were read a second time."""


class DriftError(RuntimeError):
    """The source holds different rows in a range than the plan recorded."""


class StillChanging(RuntimeError):
    """A range was repaired but differs again: the source is changing right now."""


def classify(exc: BaseException) -> str:
    """'integrity', 'drift', 'fatal' or 'retry'."""
    if isinstance(exc, IntegrityError):
        return "integrity"
    if isinstance(exc, DriftError):
        return "drift"
    if isinstance(exc, (StillChanging, TimeoutError)):
        return "retry"
    message = f"{type(exc).__name__}: {exc}".lower()
    if isinstance(exc, ConfigError) or type(exc).__name__ in ("AnalysisException", "ParseException"):
        return "fatal"
    return "fatal" if any(marker in message for marker in FATAL) else "retry"


def add_digests(digests: Sequence[str]) -> str:
    """Total of the four-number digests of payload hashes (digest_src, digest_dbx)."""
    return merkle.add(digests, 4)


def pushdown_verdict(plan_text: str, key: str) -> str:
    """'pushed', 'not pushed' or 'unknown': does the query plan send a
    predicate on the key column to the source?

    Two forms are recognised: the query the plan says it sends to the external
    engine, and the list of pushed filters of the scan. A plan that shows
    neither is 'unknown'; the timed single-key probe is the check that does not
    depend on how a runtime prints its plans.
    """
    name = re.compile(r"(?<![A-Za-z0-9_])" + re.escape(key) + r"(?![A-Za-z0-9_])", flags=re.I)
    remote = re.findall(r"External engine query:[ \t]*(.*)", plan_text, flags=re.I)
    if remote:
        for query in remote:
            where = re.search(r"\bWHERE\b(.*)", query, flags=re.I)
            if where and name.search(where.group(1)):
                return "pushed"
        return "not pushed"
    lists = re.findall(r"Pushed\s?Filters:\s*\[(.*?)\]", plan_text, flags=re.S | re.I)
    if lists:
        return "pushed" if any(name.search(entry) for entry in lists) else "not pushed"
    return "unknown"


@dataclass(frozen=True)
class _Job:
    """One table in one run, fully resolved."""

    run_id: str
    source: str
    target: str
    staging: str
    manifest: str
    tag: str
    key: str
    key_type: str
    columns: tuple  # ((name, type), ...) of the source, in order
    payload: Optional[str]
    source_hash: Optional[str]
    hash_is_text: bool
    source_bytes: Optional[str]
    snapshot: Optional[str]
    append: bool
    after_publish: Optional[tuple] = None  # this table's own statements; None means the migrator's

    @property
    def raw(self) -> str:
        return self.manifest + "_raw"

    @property
    def fingerprint(self) -> str:
        shape = hashlib.sha1(json.dumps(self.columns).encode()).hexdigest()[:16]
        return json.dumps([self.source, self.target, self.key, self.payload, self.source_hash,
                           self.source_bytes, self.snapshot, self.append, shape])[:4000]


@dataclass
class _State:
    """What the event log says about one table in one run."""

    fingerprint: Optional[str] = None
    snapshot: Optional[str] = None
    plan: list = field(default_factory=list)
    last: dict = field(default_factory=dict)  # latest VERIFIED / FAILED / INVALID per range
    published: bool = False
    scanned: Optional[int] = None  # rows of the narrow pass, once it has finished
    resets: dict = field(default_factory=dict)  # range -> times it was emptied
    read_bytes: int = 0  # payload bytes asked from the source so far
    replans: int = 0
    owners: dict = field(default_factory=dict)  # session -> (ord, event) of its latest event
    failed: dict = field(default_factory=dict)  # range -> reads that failed since it last verified


@dataclass(frozen=True)
class _Piece:
    """A stretch of one range that is missing from staging: keys from `lo` up
    to, but not including, `next_lo` (to the end of the range when None)."""

    lo: Optional[str]
    next_lo: Optional[str]
    rows: int
    bytes: Optional[int]


@dataclass
class Result:
    status: str  # PUBLISHED | VERIFIED | PLANNED | EMPTY | INCOMPLETE | GATE_FAILED | ERROR
    run_id: str
    source: str
    target: str
    staging: str = ""
    batches: int = 0
    verified: int = 0
    rows: int = 0
    bytes: int = 0
    digest_src: str = ""
    digest_dbx: str = ""
    merkle_root: str = ""  # one value for every key and payload hash of the table
    read_bytes: int = 0  # payload bytes asked from the source, repeats included
    quarantined: int = 0  # rows left out because they could not be verified
    replanned: int = 0  # ranges re-planned because the source changed
    seconds: float = 0.0
    note: str = ""
    failures: list = field(default_factory=list)
    warnings: list = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return self.status in ("PUBLISHED", "VERIFIED", "PLANNED")

    @property
    def read_ratio(self) -> Optional[float]:
        """Bytes asked from the source per byte stored. 1.0 means nothing was read twice."""
        return round(self.read_bytes / self.bytes, 4) if self.bytes else None

    def report(self) -> dict:
        keep = ("status", "run_id", "source", "target", "batches", "verified", "rows", "bytes", "digest_src",
                "digest_dbx", "merkle_root", "read_bytes", "quarantined", "replanned", "note")
        return {**{name: getattr(self, name) for name in keep}, "read_ratio": self.read_ratio,
                "seconds": round(self.seconds, 1), "warnings": self.warnings[:10]}

    def summary(self) -> str:
        lines = [
            f"{self.source} -> {self.target}",
            f"  status   {self.status}" + (f"  ({self.note})" if self.note else ""),
            f"  run id   {self.run_id}",
            f"  ranges   {self.verified}/{self.batches} verified" + (f", {self.replanned} re-planned" if self.replanned else ""),
            f"  rows     {self.rows:,}    payload bytes {self.bytes:,}",
        ]
        if self.bytes:
            lines.append(f"  source   {self.read_bytes:,} payload bytes read ({self.read_ratio}x of what is stored)")
        if self.quarantined:
            lines.append(f"  held     {self.quarantined:,} row(s) left out, listed in fm_quarantine")
        if self.digest_dbx:
            lines.append(f"  digest   source {self.digest_src or '-'}")
            lines.append(f"           stored {self.digest_dbx}")
        if self.merkle_root:
            lines.append(f"  merkle   {self.merkle_root}")
        lines += [f"  failed   {f}" for f in self.failures[:10]]
        lines += [f"  warning  {w}" for w in self.warnings[:10]]
        return "\n".join(lines)


class FederatedTableMigrator:
    # Tuning that rarely needs changing; set on the instance when it does.
    REPAIR_KEYS = 1000  # above this many differing keys a range is read again instead of repaired by key
    BISECT = True  # after a failed read, read what is missing in pieces that halve with every failure
    MAX_SPLITS = 6  # smallest piece: 1/64 of a range
    PROBE_SECONDS = 120.0  # a single-key read must answer within this, or the predicate is not reaching the source
    PROBE_BYTES = 64 * 1024**2  # largest document the pre-flight fetches to check the hash column
    STALL_SECONDS = 900.0  # shortest deadline of a source read
    MIN_MB_PER_SECOND = 1.0  # a range slower than this is cancelled and retried
    BREAKER = 6  # failed reads in a row before every stream pauses
    COOLOFF_SECONDS = 60.0  # first pause; doubles with each failed probe
    MAX_TRIPS = 5  # failed probes before the run stops reading
    LEASE_SECONDS = 240.0  # another session that logged within this time owns the run; 0 turns the lease off
    CONTROL_SECONDS = 60.0  # how often the control table is read
    READ_BATCH_BYTES = 256 * 1024**2  # most payload bytes one batch of the Parquet reader may have to hold
    UNSIZED_READ_BATCH = 64  # rows per reader batch when the source reports no payload lengths
    CANARY_BYTES = 64 * 1024**2  # a document this large: its range is copied and verified first, alone; 0 turns this off
    # Parquet looks at the size of a page and of a row group only after 100 rows
    # by default. A hundred large documents are then one page and one row group
    # of several gigabytes, more than a writer or a reader can hold in one piece.
    # Checked from the first row, row groups stay near their 128 MB target.
    WRITE_CHECKS = {"parquet.page.size.row.check.min": "1", "parquet.block.size.row.check.min": "1"}

    def __init__(
        self,
        target_schema: str,
        control_schema: Optional[str] = None,
        *,
        spark: Any = None,
        staging_schema: Optional[str] = None,
        batch_gb: float = 4.0,
        batch_rows: int = 1_000_000,
        max_streams: int = 8,
        start_streams: int = 2,
        max_attempts: int = 5,
        retry_seconds: float = 30.0,
        drift: str = "fail",
        on_bad: str = "fail",
        fetch_mb: int = 64,
        read_hints: bool = True,
        hash_column: str = "sha256",
        table_format: str = "delta",
        file_mb: int = 1024,
        compression: Optional[str] = None,
        max_doc_mb: int = 1024,
        allow_empty: bool = False,
        lineage: bool = False,
        preflight: bool = True,
        merkle: bool = True,
        after_publish: Sequence[str] = (),
        report_dir: Optional[str] = None,
    ):
        """
        target_schema   "catalog.schema" that receives the tables
        control_schema  "catalog.schema" for the event log, key manifests, quarantine and control table
        staging_schema  where tables are built before they are published; default is the control
                        schema when it is in the target's catalog (readers of the target schema then
                        never see unfinished data), otherwise the target schema
        batch_gb        payload bytes per range when the source reports lengths
        batch_rows      rows per range otherwise
        max_streams     ceiling on concurrent source reads; the run starts at start_streams
        drift           "fail": a range the source changed after planning blocks publishing and is
                        not read again; "follow": the range is re-planned from a narrow re-read and
                        only the documents that differ are fetched
        on_bad          what to do with a document that still does not match the source hash after
                        it was read a second time. "fail": nothing is published; "quarantine": it is
                        left out, listed in fm_quarantine, and the rest is published
        fetch_mb        target size of one JDBC fetch; turned into a row count per range
        read_hints      send WITH ('fetchSize' n) to the federated table
        hash_column     name of the SHA-256 column added when the source supplies no hash
        file_mb         target size of the data files written for a range
        compression     Parquet codec for staging writes; None keeps the table default
        max_doc_mb      a larger single payload stops the run at planning, before it is read
        allow_empty     publish an empty table when the source returns no rows
        lineage         add _fm_range and _fm_loaded_at columns to the copy
        preflight       check publish rights and predicate pushdown before the first range is read
        merkle          build a Merkle tree over every key and payload hash, put its root on the
                        published table, and allow prove()
        after_publish   SQL statements run once the table is published; {table} is the target.
                        migrate(after_publish=[...]) replaces them for one table
        report_dir      folder (for example a Unity Catalog volume) that receives the final report of
                        every published run and every sign-off as a JSON file. Files are never
                        overwritten. Use a place the migration identity cannot rewrite afterwards
        """
        if drift == "accept":  # 0.2 name; it copied without reconciling, which 0.3 no longer offers
            drift = "follow"
        if drift not in ("fail", "follow"):
            raise ConfigError("drift must be 'fail' or 'follow'")
        if on_bad not in ("fail", "quarantine"):
            raise ConfigError("on_bad must be 'fail' or 'quarantine'")
        self.target_schema = ".".join(parts(target_schema, 2))
        catalog = parts(target_schema, 2)[0]
        self.control_schema = ".".join(parts(control_schema or f"{catalog}.migration", 2))
        self.staging_schema = ".".join(parts(staging_schema, 2)) if staging_schema else None
        self.spark = spark or _active_spark()
        self.batch_bytes = max(1, int(batch_gb * 1024**3))
        self.batch_rows = max(1, int(batch_rows))
        self.max_streams = max(1, int(max_streams))
        self.start_streams = max(1, int(start_streams))
        self.max_attempts = max(1, int(max_attempts))
        self.retry_seconds = float(retry_seconds)
        self.drift, self.on_bad = drift, on_bad
        self.fetch_bytes = max(1, int(fetch_mb)) * 1024**2
        self.read_hints = bool(read_hints)
        self.hash_column = hash_column
        self.format = table_format
        self.file_bytes = max(1, int(file_mb)) * 1024**2
        self.compression = compression
        self.max_doc_bytes = max(1, int(max_doc_mb)) * 1024**2
        self.allow_empty, self.lineage, self.preflight = bool(allow_empty), bool(lineage), bool(preflight)
        self.merkle, self._merkle_checked = bool(merkle), False
        self.after_publish = list(after_publish)
        self.report_dir = report_dir or None
        self.log_table = f"{self.control_schema}.fm_log"
        self.quarantine_table = f"{self.control_schema}.fm_quarantine"
        self.control_table = f"{self.control_schema}.fm_control"
        self.owner = uuid.uuid4().hex[:12]
        self.last_plan_info: dict = {}
        self.last_flow: Optional[Aimd] = None
        self._log_ready = False
        self._lock = threading.RLock()
        self._manifest_lock = threading.Lock()
        self._resets: dict = {}
        self._held_keys: dict = {}
        self._control_at = float("-inf")

    # ------------------------------------------------------------------ public
    def migrate(
        self,
        source: str,
        key: str,
        *,
        payload: Optional[str] = None,
        source_hash: Optional[str] = None,
        source_bytes: Optional[str] = None,
        target: Optional[str] = None,
        snapshot: Optional[str] = None,
        run_id: Optional[str] = None,
        publish: bool = True,
        replace: bool = False,
        append: bool = False,
        dry_run: bool = False,
        takeover: bool = False,
        after_publish: Optional[Sequence[str]] = None,
    ) -> Result:
        """
        source        three-part name of the foreign table, or of a view over it
        key           split column: integer, decimal, date or timestamp, indexed on the source
        payload       binary column to hash (the zipped document)
        source_hash   column holding the source's SHA-256 of `payload` (binary, or hex text)
        source_bytes  column holding the source's byte length of `payload`
        snapshot      optional predicate AND-ed into the plan and every read
        run_id        pass the same value again to resume
        replace       swap an existing target at publish time (the old table is kept aside)
        append        tail load: add rows to an existing target. Without `snapshot`, the rows
                      whose key is above the target's largest key are copied
        takeover      continue a run that another session still appears to hold
        after_publish statements for this table, instead of the migrator's own
        """
        started = time.monotonic()
        job = self._job(run_id or uuid.uuid4().hex, source, key, payload, source_hash, source_bytes, target,
                        snapshot, append)
        if after_publish is not None:
            job = dataclasses.replace(job, after_publish=tuple(after_publish))
        result = Result("INCOMPLETE", job.run_id, job.source, job.target, job.staging)
        self._ensure_log()
        state = self._state(job)
        if append and snapshot is None:  # the tail is fixed when the run starts and kept on resume
            tail = state.snapshot if state.fingerprint else self._tail(job)
            job = dataclasses.replace(job, snapshot=tail)
        self._take_lease(job, state, takeover)
        release = self._heartbeat(job)
        try:
            return self._migrate(job, state, result, started, publish, replace, dry_run)
        finally:
            release()

    def migrate_all(self, tables: Sequence[dict], *, run_id: Optional[str] = None, **common: Any) -> list:
        """Migrate tables one after another under one run_id. Each entry is the
        keyword arguments of migrate()."""
        run_id = run_id or uuid.uuid4().hex
        results = []
        for table in tables:
            args = {**common, **table}
            try:
                results.append(self.migrate(run_id=run_id, **args))
            except Exception as exc:  # one broken table must not stop the rest
                log.error("%s failed: %s", args.get("source"), exc)
                results.append(Result("ERROR", run_id, str(args.get("source")), str(args.get("target") or ""), note=str(exc)))
        return results

    def compare(self, source: str, key: str, *, target: Optional[str] = None, source_bytes: Optional[str] = None,
                snapshot: Optional[str] = None, sample: int = 20, change_marker: Optional[str] = None) -> dict:
        """What changed on the source since the copy: one narrow pass (key and
        length), compared with the target on Databricks. Finds rows that are
        new, gone, or whose length changed. Changes nothing.

        `change_marker` names a column that changes whenever a row does (a
        rowversion, or a modified date) and that the copy carries too. With it
        the pass also finds documents replaced by one of the same length."""
        src = parts(source, 3)
        target = self._target(source, target)
        columns = {f.name.lower(): f.name for f in self.spark.table(qn(target)).schema.fields}
        if key.lower() not in columns:
            raise ConfigError(f"key column {key!r} is not in {target}")
        if source_bytes and source_bytes.lower() not in columns:
            raise ConfigError(f"source_bytes column {source_bytes!r} is not in {target}")
        if change_marker and change_marker.lower() not in columns:
            raise ConfigError(f"change_marker column {change_marker!r} is not in {target}: the copy must carry it "
                              "(add it to the source view before the load)")
        marked = bool(change_marker)
        s_m, t_m = (", MAX(m) AS m", f", MAX({qi(columns[change_marker.lower()])}) AS m") if marked else ("", "")
        k = qi(columns[key.lower()])
        length = f"CAST({qi(columns[source_bytes.lower()])} AS BIGINT)" if source_bytes else "CAST(NULL AS BIGINT)"
        scratch = f"{self.control_schema}.fm_cmp_{uuid.uuid4().hex[:10]}"
        where = f" WHERE {snapshot}" if snapshot else ""
        try:
            source_rows = scan_source(self, source=".".join(src), key=key, bytes_col=source_bytes, snapshot=snapshot,
                                      raw=scratch, hint=self._hint(100_000), marker_col=change_marker)
            same_marker = " AND s.m <=> t.m" if marked else ""
            in_place = "WHEN NOT (s.b <=> t.b) THEN 'size_changed' ELSE 'changed_in_place'" if marked else "ELSE 'size_changed'"
            diff = f"""
                SELECT CAST(COALESCE(s.k, t.k) AS STRING) AS k,
                       CASE WHEN t.c IS NULL THEN 'missing_in_target' WHEN s.c IS NULL THEN 'gone_from_source'
                            WHEN s.c <> t.c THEN 'count_differs' {in_place} END AS kind
                FROM (SELECT k, COUNT(*) AS c, SUM(b) AS b{s_m} FROM {qn(scratch)} GROUP BY k) s
                FULL OUTER JOIN (SELECT {k} AS k, COUNT(*) AS c, SUM({length}) AS b{t_m} FROM {qn(target)}{where} GROUP BY {k}) t
                  ON s.k <=> t.k
                WHERE NOT (s.c <=> t.c AND s.b <=> t.b{same_marker})"""
            out = {"source_rows": source_rows,
                   "target_rows": int(self._scalar(f"SELECT COUNT(*) FROM {qn(target)}{where}")),
                   "missing_in_target": 0, "gone_from_source": 0, "count_differs": 0, "size_changed": 0,
                   **({"changed_in_place": 0} if marked else {}), "samples": {}}
            for row in self._rows(f"SELECT kind, COUNT(*) AS n FROM ({diff}) GROUP BY kind"):
                out[row["kind"]] = int(row["n"])
            for row in self._rows(f"SELECT kind, k FROM (SELECT kind, k, row_number() OVER (PARTITION BY kind ORDER BY k) AS r "
                                  f"FROM ({diff})) WHERE r <= {int(sample)}"):
                out["samples"].setdefault(row["kind"], []).append(row["k"])
            return out
        finally:
            self._drop(scratch)

    def spot_check(self, source: str, key: str, **options: Any) -> dict:
        """Read a sample of rows again by key, WITHOUT their payload and hash,
        and compare every other column with the copy. See checks.spot_check."""
        from . import checks

        return checks.spot_check(self, source, key, **options)

    def signoff(self, source: str, key: str, **options: Any) -> dict:
        """The evidence for a cutover decision in one report: what the runs
        recorded, what compare() finds now, and a spot check of the other
        columns. One narrow pass over the source. See checks.signoff."""
        from . import checks

        return checks.signoff(self, source, key, **options)

    def validate(self, target: str, run_id: str, **options: Any) -> dict:
        """Check what the documents of a published run ARE: every stored payload
        is hashed again, unpacked as a stream (zip, gzip or plain, told from the
        bytes), parsed as XML and, with `xsd`, validated against its schema.

        The load proves the copy is exact; this proves the content is sound.
        It reads the Delta copy only: nothing is asked of the source.

        xsd              None (well-formed only), the path of one XSD, or a
                         mapping {root element name or '*': path}. Put the
                         files where the workers can read them (a volume)
        xml_encoding     one encoding or a list of them, tried in order on a
                         document that does not parse as it declares itself
                         (['windows-1250', 'ISO-8859-2']). Correctly labelled
                         documents are not touched by it
        max_unpacked_mb  a document that unpacks to more is TOO_LARGE (4096)
        ranges           validate at most this many ranges now (a first look)
        transport        how documents reach the Python workers: 'arrow'
                         (batches sized from the largest document) or 'rows'
                         (needs neither pyarrow nor pandas). None tries Arrow
                         and falls back to rows where the cluster cannot run it

        Resumable: a range that was validated is skipped, so start it again
        after a stop. One row per document goes to fm_xml, one per range to
        fm_xml_ranges, both in the control schema. Returns counts per status,
        the first findings and a text; `ok` is True when every range is done
        and every document passed. See validation.run.
        """
        from . import validation

        return validation.run(self, target, run_id, **options)

    def extract(self, target: str, run_id: str, **options: Any) -> dict:
        """Write the documents of a published run as readable XML: unpacked,
        decoded and stored as text, one row per XML document, in a table of
        its own next to the bronze table.

        Container (zip, gzip, plain) and encoding are worked out per document
        exactly as validate() does, so a column that mixes them comes out as
        one column of text. It reads the Delta copy only.

        into             the table to write (default: the target's name with
                         `_xml` added). Key column as in the target, then
                         entry, xml, encoding, status, error, sha256, xml_bytes
        xml_encoding     fallback encodings for documents that do not parse
                         as they declare themselves, as for validate()
        max_unpacked_mb  a document that unpacks to more gets no text (1024;
                         one cell of text holds less than 2 GB)
        ranges, transport  as for validate()

        The text differs from the original document in its first line only: a
        byte order mark is dropped and a declared encoding is rewritten to
        UTF-8. A document that does not parse gets a row with its status and
        no text. Resumable. The bronze table stays the record: this table can
        be dropped and made again. See extraction.run.
        """
        from . import extraction

        return extraction.run(self, target, run_id, **options)

    def selftest(self, source: Optional[str] = None, key: Optional[str] = None, **options: Any) -> dict:
        """Prove on this compute what the local tests cannot: Delta, the rename
        between schemas, idempotent writes, large documents, cancellation and,
        with `source`, the federation hints. Reads no payload from the source.
        See selftest.run."""
        from . import selftest

        return selftest.run(self, source=source, key=key, **options)

    def cleanup(self, source: str, *, run_id: str, target: Optional[str] = None) -> list:
        """Drop what an abandoned run left behind: its staging table and
        planning scratch, and its key manifest unless the run was published."""
        names = self._names(run_id, source, target)
        self._ensure_log()
        published = bool(self._rows(f"SELECT 1 FROM {qn(self.log_table)} WHERE run_id = {text(run_id)} "
                                    f"AND tbl = {text(names['target'])} AND event = 'PUBLISHED' LIMIT 1"))
        doomed = [names["staging"], names["manifest"] + "_raw", names["manifest"] + "_p", names["manifest"] + "_i"]
        if not published:
            doomed.append(names["manifest"])
        dropped = [t for t in doomed if self._exists(t)]
        for table in dropped:
            self._drop(table)
        return dropped

    def prove(self, target: str, run_id: str, key: Any) -> dict:
        """Proof that one document is part of what a run verified and published.

        Returns the document's key, the SHA-256 of its payload, and the hashes
        that lead from the two to the table's Merkle root. merkle.verify_proof()
        checks it with nothing but SHA-256. Reads the keys and hashes of one
        range of the target; no payload, and nothing from the source.
        """
        try:
            target = ".".join(parts(target, 3))
        except ConfigError:
            target = f"{self.target_schema}.{parts(target, 1)[0]}"
        self._ensure_log()
        state = self._state_of(run_id, target)
        done = [state.last.get(b.seq) or {} for b in state.plan]
        if not state.plan or not all(r.get("event") == "VERIFIED" and r.get("merkle") for r in done):
            raise ConfigError(f"run {run_id!r} of {target} has no Merkle roots: it is not fully verified, or it ran with merkle off")
        try:
            _, _, key_name, payload, source_hash = json.loads(state.fingerprint)[:5]
        except (TypeError, ValueError) as exc:
            raise ConfigError(f"the settings of run {run_id!r} cannot be read back from the log") from exc
        columns = {f.name.lower(): (f.name, f.dataType.simpleString()) for f in self.spark.table(qn(target)).schema.fields}
        key_column, key_type = columns[key_name.lower()]
        k, content = qi(key_column), "CAST(NULL AS BINARY)"
        if payload:
            hash_column, hash_type = columns[(source_hash or self.hash_column).lower()]
            content = qi(hash_column) if hash_type == "binary" else f"try_to_binary({qi(hash_column)}, 'hex')"
        wanted = key_literal(str(key), key_type)
        located, _ = self._locate(key_type, state.plan, [str(key)])
        if not located:
            raise ConfigError(f"key {key} lies outside every range of run {run_id!r}")
        position = next(i for i, b in enumerate(state.plan) if b.seq in located)
        batch = state.plan[position]
        rows = self._rows(f"SELECT CAST({k} AS STRING) AS k, hex({content}) AS c, hex({leaf_sql(k, content)}) AS leaf, "
                          f"{k} <=> {wanted} AS mine FROM {qn(target)} WHERE {batch.predicate}")
        mine = [r for r in rows if r["mine"]]
        if not mine:
            raise ConfigError(f"key {key} is not in {target}")
        leaves = sorted(bytes.fromhex(r["leaf"]) for r in rows)
        if merkle.sealed(len(leaves), merkle.top(leaves)).hex() != done[position]["merkle"]:
            raise IntegrityError(f"range {batch.seq} of {target} no longer matches the Merkle root recorded when it was "
                                 "verified: the table changed after it was published")
        leaf = bytes.fromhex(mine[0]["leaf"])
        roots = [bytes.fromhex(r["merkle"]) for r in done]
        return {
            "target": target, "run_id": run_id, "key": mine[0]["k"], "content": (mine[0]["c"] or "").lower(),
            "leaf": leaf.hex(), "range": batch.seq, "range_rows": len(leaves),
            "range_path": merkle.path(leaves, leaves.index(leaf)), "range_root": roots[position].hex(),
            "ranges": len(roots), "table_path": merkle.path(roots, position), "table_root": merkle.table_root(roots).hex(),
        }

    # ------------------------------------------------------- storage primitives
    # Everything that changes or reads a table goes through these methods.
    def _append(self, df: Any, table: str, *, txn: Optional[tuple] = None, rows_per_file: Optional[int] = None,
                staging: bool = False) -> None:
        writer = df.write.format(self.format).mode("append")
        if txn and self.format == "delta":  # the same range and generation can only land once
            writer = writer.option("txnAppId", txn[0]).option("txnVersion", int(txn[1]))
        if rows_per_file:
            writer = writer.option("maxRecordsPerFile", int(rows_per_file))
        if staging and self.compression:
            writer = writer.option("compression", self.compression)
        writer.saveAsTable(qn(table))

    def _rename(self, source: str, target: str) -> None:
        self.spark.sql(f"ALTER TABLE {qn(source)} RENAME TO {qn(target)}")

    def _delete(self, table: str, predicate: str) -> None:
        self.spark.sql(f"DELETE FROM {qn(table)} WHERE {predicate}")

    def _drop(self, table: str) -> None:
        self.spark.sql(f"DROP TABLE IF EXISTS {qn(table)}")

    def _create(self, table: str, columns_ddl: str) -> None:
        self.spark.sql(f"CREATE TABLE IF NOT EXISTS {qn(table)} ({columns_ddl}) USING {self.format}")

    def _exists(self, table: str) -> bool:
        return bool(self.spark.catalog.tableExists(qn(table)))

    def _prop(self, table: str, name: str) -> Optional[str]:
        rows = self.spark.sql(f"SHOW TBLPROPERTIES {qn(table)} ({text(name)})").collect()
        return rows[0]["value"] if rows else None

    def _rows(self, sql: str) -> list:
        return self.spark.sql(sql).collect()

    def _scalar(self, sql: str) -> Any:
        return self._rows(sql)[0][0]

    # -------------------------------------------------------------- event log
    def _ensure_log(self) -> None:
        if self._log_ready:
            return
        for table, schema in ((self.log_table, LOG_SCHEMA), (self.quarantine_table, QUARANTINE_SCHEMA),
                              (self.control_table, CONTROL_SCHEMA)):
            self._create(table, schema)
            have = {c.lower() for c in self.spark.table(qn(table)).columns}
            missing = [c for c in schema.split(", ") if c.split()[0].lower() not in have]
            if missing:  # a table written by an earlier version
                self.spark.sql(f"ALTER TABLE {qn(table)} ADD COLUMNS ({', '.join(missing)})")
        self._log_ready = True

    def _events(self, job: _Job, events: Sequence[dict]) -> None:
        """Append events. The log is append-only: blind appends never conflict,
        so parallel ranges need no lock and no retry loop."""
        now = _dt.datetime.now(_dt.timezone.utc).replace(tzinfo=None)
        rows = []
        for i, event in enumerate(events):
            row = {"run_id": job.run_id, "tbl": job.target, "seq": -1, "ord": time.time_ns() + i, "ts": now,
                   "owner": self.owner, **event}
            row["detail"] = (row.get("detail") or "")[:4000] or None
            rows.append(tuple(row.get(c) for c in LOG_COLUMNS))
        self._append(self.spark.createDataFrame(rows, schema=LOG_SCHEMA), self.log_table)

    def _event(self, job: _Job, event: str, **fields: Any) -> None:
        self._events(job, [dict(event=event, **fields)])

    def _event_safe(self, job: _Job, event: str, **fields: Any) -> None:
        """For places where a failed log write must not hide what just happened."""
        try:
            self._event(job, event, **fields)
        except Exception as exc:  # noqa: BLE001
            log.error("%s: could not write the %s event: %s", job.target, event, exc)

    def _state(self, job: _Job) -> _State:
        return self._state_of(job.run_id, job.target)

    def _state_of(self, run_id: str, target: str) -> _State:
        rows = self._rows(
            f"SELECT * FROM {qn(self.log_table)} WHERE run_id = {text(run_id)} AND tbl = {text(target)}")
        state, plan = _State(), {}
        for row in sorted((r.asDict() for r in rows), key=lambda r: r["ord"]):
            event, seq = row["event"], row["seq"]
            state.read_bytes += int(row.get("src_bytes") or 0)
            if row.get("owner"):
                state.owners[row["owner"]] = (row["ord"], event)
            if event == "RUN":
                if state.fingerprint is None:
                    state.fingerprint, state.snapshot = row["detail"], row["predicate"]
            elif event == "SCANNED":
                state.scanned = int(row["rows"] or 0)
            elif event == "PLAN":
                plan[seq] = Batch(seq, row["predicate"], row["exp_rows"], row["exp_bytes"], row["lo"], row["hi"],
                                  row.get("exp_max"), row.get("keys"))
            elif event == "REPLAN" and seq in plan:
                plan[seq] = dataclasses.replace(plan[seq], rows=row["exp_rows"], bytes=row["exp_bytes"],
                                                max_bytes=row.get("exp_max"), keys=row.get("keys"))
                state.replans += 1
            elif event in ("RESET", "REPAIR"):  # rows of the range were deleted: a new write generation
                state.resets[seq] = state.resets.get(seq, 0) + 1
            elif event == "PUBLISHED":
                state.published = True
            elif event in ("VERIFIED", "FAILED", "INVALID"):
                state.last[seq] = row
                if event == "VERIFIED":
                    state.failed[seq] = 0
                elif event == "FAILED" and (row["detail"] or "").startswith("retry"):
                    state.failed[seq] = state.failed.get(seq, 0) + 1
        state.plan = [plan[s] for s in sorted(plan)]
        return state

    # ------------------------------------------------------------------ lease
    def _others(self, state: _State) -> list:
        now = time.time_ns()
        return [(owner, (now - at) / 1e9) for owner, (at, event) in state.owners.items()
                if owner != self.owner and event != "RELEASE" and (now - at) / 1e9 < self.LEASE_SECONDS]

    def _take_lease(self, job: _Job, state: _State, takeover: bool) -> None:
        """One session per run. A session that stops cleanly releases the run;
        one that died stops logging and loses it after LEASE_SECONDS."""
        if not self.LEASE_SECONDS:
            return

        def refuse(others: list) -> None:
            owner, age = min(others, key=lambda o: o[1])
            raise ConfigError(f"run {job.run_id!r} of {job.target} is active in another session ({owner}, last "
                              f"heard {age:.0f} s ago). Wait for it, or pass takeover=True if it is gone")

        if not takeover and self._others(state):
            refuse(self._others(state))
        self._event(job, "HEARTBEAT", detail="lease taken")
        if not takeover and self._others(self._state(job)):  # two sessions started together: both step back
            self._event_safe(job, "RELEASE")
            refuse(self._others(self._state(job)) or [("another session", 0.0)])

    def _heartbeat(self, job: _Job) -> Callable[[], None]:
        if not self.LEASE_SECONDS:
            return lambda: None
        stop = threading.Event()

        def beat() -> None:
            while not stop.wait(self.LEASE_SECONDS / 4):
                self._event_safe(job, "HEARTBEAT")

        thread = threading.Thread(target=beat, name="fm-heartbeat", daemon=True)
        thread.start()

        def release() -> None:
            stop.set()
            thread.join(timeout=10)
            self._event_safe(job, "RELEASE")

        return release

    # ----------------------------------------------------------------- set-up
    def _target(self, source: str, target: Optional[str]) -> str:
        """Three-part target name. `target` may be a full name, or just a table
        name inside target_schema; without it the source table's name is used."""
        if not target:
            return f"{self.target_schema}.{parts(source, 3)[2].lower()}"
        try:
            return ".".join(parts(target, 3))
        except ConfigError:
            return f"{self.target_schema}.{parts(target, 1)[0]}"

    def _names(self, run_id: str, source: str, target: Optional[str]) -> dict:
        src = parts(source, 3)
        target = self._target(source, target)
        tgt = parts(target, 3)
        control_catalog = parts(self.control_schema, 2)[0]
        staging_schema = self.staging_schema or (self.control_schema if control_catalog == tgt[0] else f"{tgt[0]}.{tgt[1]}")
        if parts(staging_schema, 2)[0] != tgt[0]:
            raise ConfigError(f"staging_schema {staging_schema} must be in catalog {tgt[0]}: a table is published by "
                              "renaming it, and a rename cannot leave its catalog")
        # The FULL run id goes into the name through a hash: two runs can never share staging.
        tag = hashlib.sha1(f"{run_id}|{target}".encode()).hexdigest()[:10]
        safe = re.sub(r"\W", "_", tgt[2])
        return {"source": ".".join(src), "target": target, "tag": tag, "staging_schema": staging_schema,
                "staging": f"{staging_schema}.fm_stg_{safe}_{tag}", "manifest": f"{self.control_schema}.fm_keys_{safe}_{tag}"}

    def _job(self, run_id, source, key, payload, source_hash, source_bytes, target, snapshot, append=False) -> _Job:
        names = self._names(run_id, source, target)
        schema = self.spark.table(qn(source)).schema  # catalog metadata only; reads no rows
        columns = tuple((f.name, f.dataType.simpleString()) for f in schema.fields)
        by_lower = {name.lower(): (name, dtype) for name, dtype in columns}

        def column(name: Optional[str], role: str) -> Optional[tuple]:
            if name is None:
                return None
            if name.lower() not in by_lower:
                raise ConfigError(f"{role} column {name!r} is not in {source}")
            return by_lower[name.lower()]

        key_col = column(key, "key")
        check_key_type(key_col[1])
        if key_col[1].lower() == "timestamp":
            zone = self.spark.conf.get("spark.sql.session.timeZone")
            if not fixed_offset_zone(zone):
                raise ConfigError(f"key {key!r} is a timestamp and the session time zone is {zone}: range boundaries pass "
                                  "through local time, which repeats an hour every autumn. Set "
                                  "spark.sql.session.timeZone to UTC for this job")
        payload_col, hash_col, bytes_col = column(payload, "payload"), column(source_hash, "source_hash"), column(source_bytes, "source_bytes")
        if payload_col and payload_col[1] != "binary":
            raise ConfigError(f"payload column {payload!r} is {payload_col[1]}, not binary: hash the bytes the source stores "
                              "(cast to varbinary in a source view), not a re-encoded string")
        if hash_col and not payload_col:
            raise ConfigError("source_hash needs payload")
        hash_is_text = bool(hash_col) and hash_col[1] != "binary"
        if hash_is_text and not re.match(r"(string|varchar|char)", hash_col[1]):
            raise ConfigError(f"source_hash column {source_hash!r} must be binary or hex text, not {hash_col[1]}")
        added = ([self.hash_column] if payload_col and not hash_col else []) + ([n for n, _ in LINEAGE] if self.lineage else [])
        clash = [name for name in added if name.lower() in by_lower]
        if clash:
            raise ConfigError(f"{source} already has a column named {clash[0]!r}"
                              + ("; set hash_column" if clash[0] == self.hash_column else "; turn lineage off"))
        return _Job(
            run_id=run_id, source=names["source"], target=names["target"], staging=names["staging"],
            manifest=names["manifest"], tag=names["tag"],
            key=key_col[0], key_type=key_col[1], columns=columns,
            payload=payload_col and payload_col[0], source_hash=hash_col and hash_col[0], hash_is_text=hash_is_text,
            source_bytes=bytes_col and bytes_col[0], snapshot=snapshot, append=bool(append),
        )

    def _tail(self, job: _Job) -> Optional[str]:
        """Predicate for a tail load: keys above the largest one already in the target."""
        if not self._exists(job.target):
            raise ConfigError(f"append=True needs an existing table, and {job.target} does not exist")
        top = self._scalar(f"SELECT CAST(MAX({qi(job.key)}) AS STRING) FROM {qn(job.target)}")
        return f"{qi(job.key)} > {key_literal(top, job.key_type)}" if top is not None else None

    def _hint(self, fetch_rows: int) -> str:
        return f" WITH ('fetchSize' {int(fetch_rows)})" if self.read_hints else ""

    def _where(self, job: _Job, *conditions: str) -> str:
        return self._where_of(job.snapshot, *conditions)

    @staticmethod
    def _where_of(snapshot: Optional[str], *conditions: str) -> str:
        every = [f"({c})" for c in conditions if c] + ([f"({snapshot})"] if snapshot else [])
        return " WHERE " + " AND ".join(every) if every else ""

    def _length(self, job: _Job) -> str:
        return f"CAST({qi(job.source_bytes)} AS BIGINT)" if job.source_bytes else "CAST(NULL AS BIGINT)"

    def _retrying(self, action: Callable[[], Any], what: str) -> Any:
        for attempt in range(1, self.max_attempts + 1):
            try:
                return action()
            except Exception as exc:  # noqa: BLE001
                if classify(exc) != "retry" or attempt == self.max_attempts:
                    raise
                log.warning("%s failed (attempt %d), will retry: %s", what, attempt, str(exc)[:300])
                time.sleep(min(600.0, self.retry_seconds * 2 ** (attempt - 1)) * (0.5 + random.random()))

    def _plan(self, job: _Job, scanned: Optional[int]) -> list:
        """The narrow pass (unless its result is already here), then the cut."""
        if scanned is None or not self._exists(job.raw):
            rows = self._retrying(lambda: scan_source(
                self, source=job.source, key=job.key, bytes_col=job.source_bytes, snapshot=job.snapshot,
                raw=job.raw, hint=self._hint(100_000)), f"{job.target}: planning pass")
            self._event(job, "SCANNED", rows=rows)
        by_bytes = job.source_bytes is not None
        # With the tree on, no range may hold more rows than one tree takes: a
        # table of small documents would otherwise end up without a root.
        max_rows = merkle.MAX_LEAVES if self.merkle else None
        if max_rows and not by_bytes and self.batch_rows > max_rows:
            log.warning("%s: batch_rows=%s is above the %s rows one Merkle tree takes; ranges are cut at %s rows. "
                        "Pass merkle=False to keep larger ranges", job.target, f"{self.batch_rows:,}", f"{max_rows:,}",
                        f"{max_rows:,}")
        plan, info = cut_manifest(self, raw=job.raw, manifest=job.manifest, key=job.key, key_type=job.key_type,
                                  by_bytes=by_bytes, target=self.batch_bytes if by_bytes else self.batch_rows,
                                  max_rows=max_rows)
        self.last_plan_info = info
        if by_bytes:  # before a single payload is asked for
            big = self._rows(f"SELECT CAST(k AS STRING) AS k, b FROM {qn(job.manifest)} WHERE b > {self.max_doc_bytes} "
                             "ORDER BY b DESC LIMIT 20")
            if big:
                listing = ", ".join(f"{r['k']} ({int(r['b']) / 1024**2:,.0f} MB)" for r in big)
                raise ConfigError(f"{job.source} holds payloads above max_doc_mb={self.max_doc_bytes // 1024**2}: {listing}. "
                                  "No payload was read. Raise max_doc_mb if the cluster can hold them, or exclude them "
                                  "with a snapshot predicate and move them separately")
        self._events(job, [dict(event="PLAN", seq=b.seq, predicate=b.predicate, lo=b.lo, hi=b.hi, exp_rows=b.rows,
                                exp_bytes=b.bytes, exp_max=b.max_bytes, keys=b.keys) for b in plan])
        self._drop(job.raw)
        log.info("%s: planned %d ranges for %s rows from one narrow pass", job.target, len(plan), f"{info['rows']:,}")
        return plan

    def _ensure_staging(self, job: _Job) -> None:
        ddl = [f"{qi(name)} {dtype}" for name, dtype in job.columns]
        if job.payload and not job.source_hash:
            ddl.append(f"{qi(self.hash_column)} binary")
        if self.lineage:
            ddl += [f"{qi(name)} {dtype}" for name, dtype in LINEAGE]
        self._create(job.staging, ", ".join(ddl))

    # -------------------------------------------------------------- pre-flight
    def _sc(self) -> Any:
        try:
            return self.spark.sparkContext
        except Exception:  # noqa: BLE001 - Spark Connect has none
            return None

    def _guarded(self, action: Callable[[], Any], seconds: float, what: str) -> Any:
        """Run a Spark action and cancel it if it has not finished in time, so a
        hung connection cannot hold a stream for ever."""
        sc = self._sc()
        if sc is None or not seconds:
            return action()
        group, fired = f"fm-{uuid.uuid4().hex[:12]}", threading.Event()

        def cancel() -> None:
            fired.set()
            try:
                sc.cancelJobGroup(group)
            except Exception as exc:  # noqa: BLE001
                log.error("could not cancel %s: %s", what, exc)

        timer = threading.Timer(seconds, cancel)
        timer.daemon = True
        try:
            sc.setJobGroup(group, what, True)
        except Exception:  # noqa: BLE001
            return action()
        timer.start()
        try:
            return action()
        except Exception as exc:
            if fired.is_set():
                raise TimeoutError(f"{what} did not finish within {seconds:,.0f} s and was cancelled") from exc
            raise
        finally:
            timer.cancel()
            try:
                sc.setLocalProperty("spark.jobGroup.id", None)
            except Exception:  # noqa: BLE001
                pass

    def _check_rights(self, job: _Job, replace: bool) -> None:
        """The rights that publishing needs, proven before the source is read
        at all and not after the copy."""
        if job.append:
            have = [c.lower() for c in self.spark.table(qn(job.target)).columns]
            want = [name.lower() for name, _ in job.columns] + (
                [self.hash_column.lower()] if job.payload and not job.source_hash else []) + (
                [name for name, _ in LINEAGE] if self.lineage else [])
            if have != want:
                raise ConfigError(f"{job.target} has columns {have}, this load would append {want}")
        else:  # the rights that publishing needs, proven now and not after the copy
            tgt = parts(job.target, 3)
            probe = f"{'.'.join(parts(job.staging, 3)[:2])}.fm_probe_{job.tag}"
            moved = f"{tgt[0]}.{tgt[1]}.fm_probe_{job.tag}_r"
            try:
                self._drop(probe)
                self._drop(moved)
                self._create(probe, "fm_probe int")
                self._rename(probe, moved)
                self._drop(moved)
            except Exception as exc:
                for table in (probe, moved):
                    try:
                        self._drop(table)
                    except Exception:  # noqa: BLE001
                        pass
                raise ConfigError(f"cannot create a table in {'.'.join(parts(job.staging, 3)[:2])} and rename it into "
                                  f"{tgt[0]}.{tgt[1]}, which publishing needs: {str(exc)[:500]}. Nothing was read. Fix the "
                                  "grants, or set staging_schema to the target schema") from exc
            if replace and self._exists(job.target):
                try:
                    owner = next((r[1] for r in self._rows(f"DESCRIBE TABLE EXTENDED {qn(job.target)}")
                                  if str(r[0]).strip().lower() == "owner"), "")
                    me = self._scalar("SELECT current_user()")
                except Exception:  # noqa: BLE001
                    owner, me = "", ""
                if owner and me and owner.strip().lower() != str(me).strip().lower():
                    raise ConfigError(f"replace=True has to rename {job.target}, which is owned by {owner}, not by {me}. "
                                      "Nothing was read. Transfer ownership of the table first")

    def _preflight(self, job: _Job, plan: Sequence[Batch], todo: Sequence[Batch]) -> list:
        """Does the key predicate reach SQL Server? Checked on the first range,
        before the first payload is read."""
        warnings, findings = [], {}
        stamps = [name for name, dtype in job.columns if dtype == "timestamp"]
        if stamps:
            zone = self.spark.conf.get("spark.sql.session.timeZone")
            warnings.append(f"{', '.join(stamps[:5])}: SQL Server date-times arrive as instants in the session time zone "
                            f"({zone}); check one known value before relying on them")
        position = [name for name, _ in job.columns].index(job.key)
        if self.format == "delta" and position >= 32:
            warnings.append(f"key {job.key} is column {position + 1}: Delta keeps statistics for the first 32 columns only, "
                            "so verification will scan more than its range")

        first = next((b for b in todo if b.lo is not None), None)
        if first is not None:  # does the key predicate reach SQL Server?
            verdict, plan_text = self._pushdown(self._range_sql(job, first), job.key)
            findings["pushdown"] = verdict
            if verdict == "not pushed":
                raise ConfigError(f"the key predicate is not sent to the source: every one of {len(plan):,} ranges would "
                                  f"scan all of {job.source}. No payload was read. Plan:\n{plan_text[:1500]}")
            findings.update(self._probe(job, first))
            if verdict == "unknown":
                warnings.append("the query plan does not show pushed filters in a form this version recognises; "
                                f"the single-key probe answered in {findings['probe_seconds']} s")
        for warning in warnings:
            log.warning("%s: %s", job.target, warning)
        self._event_safe(job, "PREFLIGHT", detail=json.dumps({**findings, "warnings": warnings}))
        return warnings

    def _pushdown(self, sql: str, key: str) -> tuple:
        """(verdict, plan text) for one statement: is its key predicate sent to
        the source? The formatted plan is asked first. Where it does not say,
        the plain plan is asked as well: Spark 3.5 leaves an empty list of
        pushed filters out of the formatted plan, so a scan that receives no
        predicate at all looks there like one this version cannot read."""
        first = ""
        for form in ("EXPLAIN FORMATTED ", "EXPLAIN "):
            try:
                plan_text = "\n".join(str(r[0]) for r in self._rows(form + sql))
            except Exception as exc:  # noqa: BLE001
                plan_text = f"EXPLAIN failed: {exc}"
            first = first or plan_text
            verdict = pushdown_verdict(plan_text, key)
            if verdict != "unknown":
                return verdict, plan_text
        return "unknown", first

    def _probe(self, job: _Job, first: Batch) -> dict:
        """Fetch one small document by key, with a deadline. A key predicate
        that does not reach the source makes this as slow as a scan, and the
        document itself shows whether the hash and length columns mean what the
        run assumes, before a whole range is read on that assumption."""
        keys, known = [first.lo], False
        if job.source_bytes:  # the smallest documents of the first range
            small = self._rows(f"SELECT CAST(k AS STRING) AS k FROM {qn(job.manifest)} WHERE seq = {first.seq} AND b > 0 "
                               f"AND b <= {self.PROBE_BYTES // 3} ORDER BY b, k LIMIT 3")
            if small:
                keys, known = [r["k"] for r in small], True
        where = self._where(job, f"{qi(job.key)} IN ({in_list(keys, job.key_type)})")
        check = bool(known and job.payload and job.source_hash)
        if check:
            sql = (f"/* fm:probe */ SELECT CAST({qi(job.key)} AS STRING) AS k, {qi(job.payload)} AS p, {qi(job.source_hash)} AS h, "
                   f"{self._length(job)} AS b FROM {qn(job.source)}{self._hint(10)}{where}")
        else:
            sql = f"/* fm:probe */ SELECT COUNT(*) FROM {qn(job.source)}{self._hint(1000)}{where}"
        t0 = time.monotonic()
        try:
            rows = self._guarded(lambda: self._rows(sql), self.PROBE_SECONDS, f"fm probe of {job.source}")
        except TimeoutError as exc:
            raise ConfigError(f"a read of {len(keys)} key(s) from {job.source} did not answer within {self.PROBE_SECONDS:.0f} s: "
                              "the key predicate is probably not reaching the source, or the key is not indexed. "
                              "No range was read") from exc
        out = {"probe_seconds": round(time.monotonic() - t0, 2)}
        if check and rows:
            wrong = []
            for row in rows:
                payload = bytes(row["p"]) if row["p"] is not None else None
                if payload is None:
                    continue
                actual = hashlib.sha256(payload).digest()
                try:
                    sent = (bytes.fromhex(row["h"].strip()) if job.hash_is_text else bytes(row["h"])) if row["h"] is not None else None
                except ValueError:
                    sent = None
                if sent != actual:
                    shown = row["h"] if job.hash_is_text else (bytes(row["h"]).hex() if row["h"] is not None else None)
                    wrong.append(f"key {row['k']}: {job.source_hash} = {str(shown)[:70]!r}, the payload received hashes to {actual.hex()}")
                elif row["b"] is not None and int(row["b"]) != len(payload):
                    wrong.append(f"key {row['k']}: {job.source_bytes} = {int(row['b'])}, the payload received has {len(payload)} bytes")
            if wrong and len(wrong) == len(rows):  # one bad document is the quarantine's business; all of them is the set-up
                raise ConfigError(f"{job.source}: the {len(rows)} document(s) fetched before the copy do not agree with their "
                                  f"hash or length columns ({'; '.join(wrong[:3])}). {job.source_hash} must be the SHA-256 of "
                                  f"{job.payload} as binary, or as hex text without a prefix. No range was read")
            out["columns_checked"] = len(rows)
        return out

    # ------------------------------------------------------- reading the source
    def _select(self, job: _Job, seq: int) -> str:
        columns = [qi(name) for name, _ in job.columns]
        if job.payload and not job.source_hash:
            columns.append(f"unhex(sha2({qi(job.payload)}, 256)) AS {qi(self.hash_column)}")
        if self.lineage:
            columns += [f"CAST({int(seq)} AS INT) AS `_fm_range`", "current_timestamp() AS `_fm_loaded_at`"]
        return ", ".join(columns)

    def _fetch_rows(self, job: _Job, batch: Batch) -> int:
        if not job.payload:
            return 100_000
        if not batch.bytes:  # sizes unknown: stay small
            return 1_000
        per_row = max(batch.bytes / max(1, batch.rows), (batch.max_bytes or 0) / 8, 1.0)
        return max(1, min(100_000, int(self.fetch_bytes / per_row)))

    def _range_sql(self, job: _Job, batch: Batch) -> str:
        """The statement that reads the payloads of one range. It contains no
        check: what arrives is landed, and checked from Delta."""
        return (f"/* fm:range */ SELECT {self._select(job, batch.seq)} FROM {qn(job.source)}"
                f"{self._hint(self._fetch_rows(job, batch))}{self._where(job, batch.predicate)}")

    def _keys_sql(self, job: _Job, batch: Batch, keys: Sequence[str]) -> str:
        """The statement that reads single documents again, by key."""
        return (f"/* fm:keys */ SELECT {self._select(job, batch.seq)} FROM {qn(job.source)}"
                f"{self._hint(min(1_000, self._fetch_rows(job, batch)))}"
                + self._where(job, batch.predicate, f"{qi(job.key)} IN ({in_list(keys, job.key_type)})"))

    def _piece_sql(self, job: _Job, batch: Batch, piece: _Piece) -> str:
        """The statement that reads one missing stretch of a range."""
        k, bounds = qi(job.key), []
        if piece.lo is not None:
            bounds.append(f"{k} >= {key_literal(piece.lo, job.key_type)}")
        if piece.next_lo is not None:
            bounds.append(f"{k} < {key_literal(piece.next_lo, job.key_type)}")
        return (f"/* fm:piece */ SELECT {self._select(job, batch.seq)} FROM {qn(job.source)}"
                f"{self._hint(self._fetch_rows(job, batch))}{self._where(job, batch.predicate, ' AND '.join(bounds))}")

    def _narrow_sql(self, job: _Job, batch: Batch) -> str:
        """Keys and lengths of one range as the source holds them now."""
        return (f"/* fm:narrow */ SELECT {qi(job.key)} AS k, {self._length(job)} AS b FROM {qn(job.source)}"
                f"{self._hint(100_000)}{self._where(job, batch.predicate)}")

    def _control(self, job: _Job, flow: Aimd) -> None:
        """Apply the operator's control row (stream ceiling, pause), then wait while paused."""
        while True:
            now = time.monotonic()
            with self._lock:
                due = now - self._control_at >= self.CONTROL_SECONDS
                if due:
                    self._control_at = now
            if due:
                try:
                    rows = self._rows(f"SELECT max_streams, paused FROM {qn(self.control_table)} WHERE run_id IN "
                                      f"({text(job.run_id)}, '*') ORDER BY ts DESC LIMIT 1")
                    ceiling = min(self.max_streams, int(rows[0][0])) if rows and rows[0][0] else self.max_streams
                    flow.set_ceiling(ceiling, bool(rows and rows[0][1]))
                except Exception as exc:  # noqa: BLE001
                    log.warning("could not read %s: %s", self.control_table, exc)
            if not flow.paused or flow.aborted:
                return
            time.sleep(min(5.0, max(0.05, self.CONTROL_SECONDS)))

    def _document_settings(self, job: _Job, plan: Sequence[Batch]) -> dict:
        """Session settings a run needs to write, and read back, large payloads."""
        if not job.payload:
            return {}
        settings = dict(self.WRITE_CHECKS)
        rows = self._read_batch(job, plan)
        if rows:
            settings["spark.sql.parquet.columnarReaderBatchSize"] = str(rows)
        return settings

    def _read_batch(self, job: _Job, plan: Sequence[Batch]) -> Optional[int]:
        """Rows per batch for reading stored payloads back, or None to leave
        the reader alone.

        Spark's Parquet reader fills a batch of 4,096 values per column before
        handing it on, and the bytes of one batch must fit one array (2 GB).
        With documents above half a megabyte on average a default batch does
        not fit, and the read that hashes the stored bytes fails. The batch is
        therefore sized from the largest document the plan knows of.
        """
        if not job.payload or not plan:
            return None
        sizes = [b.max_bytes for b in plan]
        if not job.source_bytes or any(size is None for size in sizes):
            return self.UNSIZED_READ_BATCH
        largest = max(sizes)
        rows = max(1, min(4096, self.READ_BATCH_BYTES // largest)) if largest > 0 else 4096
        return rows if rows < 4096 else None

    @contextlib.contextmanager
    def _settings(self, settings: dict) -> Any:
        """Session settings for the length of a run, put back afterwards.
        Yields the names that could be set."""
        previous: dict = {}
        for name, value in settings.items():
            try:
                before = self.spark.conf.get(name, None)
                self.spark.conf.set(name, str(value))
                previous[name] = before
            except Exception as exc:  # noqa: BLE001 - e.g. compute that does not allow the setting
                log.warning("could not set %s=%s: %s", name, value, str(exc)[:200])
        try:
            yield set(previous)
        finally:
            for name, before in previous.items():
                try:
                    if before is None:
                        self.spark.conf.unset(name)
                    else:
                        self.spark.conf.set(name, before)
                except Exception:  # noqa: BLE001
                    pass

    def _canary(self, job: _Job, todo: Sequence[Batch]) -> Optional[Batch]:
        """The range that holds the largest document, when that document is
        large. It has to be read anyway; read first and alone, it shows within
        one range whether this compute can land, read back and hash the
        largest document, instead of on the third day of the load."""
        if not self.CANARY_BYTES or not job.payload or len(todo) < 2:
            return None
        biggest = max(todo, key=lambda b: b.max_bytes or 0)
        return biggest if (biggest.max_bytes or 0) >= self.CANARY_BYTES else None

    def _generation(self, job: _Job, seq: int) -> int:
        with self._lock:
            return self._resets.get((job.tag, seq), 0)

    def _new_generation(self, job: _Job, seq: int, event: str, detail: str) -> None:
        """Rows of a range were deleted. The range's writes are idempotent per
        generation (see _append), so a read that follows a delete must count as
        a new write and not as a repeat of the one before."""
        self._event(job, event, seq=seq, detail=detail)
        with self._lock:
            self._resets[(job.tag, seq)] = self._resets.get((job.tag, seq), 0) + 1

    def _read(self, job: _Job, batch: Batch, piece: Optional[_Piece], flow: Aimd, acct: dict) -> tuple:
        """One read of the source into staging: a whole range, or one piece of it."""
        self._control(job, flow)
        size, rows = (batch.bytes, batch.rows) if piece is None else (piece.bytes, piece.rows)
        avg = (batch.bytes or 0) / max(1, batch.rows)
        rows_per_file = max(1, int(self.file_bytes / avg)) if avg else None
        deadline = max(self.STALL_SECONDS, (size or 0) / (self.MIN_MB_PER_SECOND * 1e6))
        if piece is None:  # a whole range can only land once per generation
            sql, txn = self._range_sql(job, batch), (f"fm:{job.tag}:{batch.seq}", self._generation(job, batch.seq) + 1)
        else:
            sql, txn = self._piece_sql(job, batch, piece), None
        with flow.slot() as streams:
            acct["reading"] = True
            acct["read"] += size or 0
            t0 = time.monotonic()
            self._guarded(lambda: self._append(self.spark.sql(sql), job.staging, txn=txn, rows_per_file=rows_per_file,
                                               staging=True),
                          deadline, f"fm range {batch.seq}{'' if piece is None else ' (piece)'} of {job.target}")
            wrote = time.monotonic() - t0
        acct["reading"] = False
        acct["landed"] += size or rows
        return streams, wrote

    def _pieces(self, job: _Job, batch: Batch, depth: int) -> list:
        """What the plan says is still missing from staging for this range, cut
        into stretches of at most 1/2**depth of the range.

        Asked after a read failed, and when a run resumes. Whatever landed
        before is kept, so only the gaps are read, and every further failure
        halves the pieces: a link that cannot carry four gigabytes in one go
        can still deliver them in sixteen parts. The cut is made from the
        manifest; the source is not asked anything.
        """
        stg, k = qn(job.staging), qi(job.key)
        if batch.lo is None:  # rows without a key: all or nothing
            there = self._scalar(f"SELECT COUNT(*) FROM {stg} WHERE {batch.predicate}")
            return [] if there else [_Piece(None, None, batch.rows, batch.bytes)]
        by_bytes = bool(job.source_bytes and batch.bytes)
        limit = max(1, -(-(batch.bytes if by_bytes else batch.rows) // 2 ** depth))
        weight = "GREATEST(COALESCE(b, 0), 1)" if by_bytes else "c"
        pieces = [_Piece(r["lo"], r["next_lo"], int(r["n"]), None if r["bytes"] is None else int(r["bytes"]))
                  for r in self._rows(f"""
            WITH planned AS (SELECT k, COUNT(*) AS c, SUM(b) AS b FROM {qn(job.manifest)} WHERE seq = {batch.seq} GROUP BY k),
                 ordered AS (SELECT k, c, b, row_number() OVER (ORDER BY k) AS pos, LEAD(k) OVER (ORDER BY k) AS next_k
                             FROM planned),
                 missing AS (SELECT o.* FROM ordered o LEFT ANTI JOIN
                             (SELECT DISTINCT {k} AS k FROM {stg} WHERE {batch.predicate}) s ON o.k <=> s.k),
                 runs AS (SELECT *, pos - row_number() OVER (ORDER BY pos) AS run FROM missing),
                 sized AS (SELECT *, SUM({weight}) OVER (PARTITION BY run ORDER BY pos) AS cum FROM runs)
            SELECT CAST(MIN(k) AS STRING) AS lo, CAST(max_by(next_k, pos) AS STRING) AS next_lo, SUM(c) AS n, SUM(b) AS bytes
            FROM sized GROUP BY run, CAST((cum - 1) DIV {limit} AS BIGINT) ORDER BY MIN(k)""")]
        missing = sum(piece.rows for piece in pieces)
        if 0 < missing <= self.REPAIR_KEYS and missing < batch.rows:
            return []  # a handful of keys: the repair by key asks the source for less than a stretch would
        return pieces

    def _read_keys(self, job: _Job, batch: Batch, keys: Sequence[str], flow: Aimd, acct: dict) -> None:
        self._control(job, flow)
        with flow.slot():
            acct["reading"] = True
            acct["read"] += int(len(keys) * (batch.bytes or 0) / max(1, batch.rows))
            self._guarded(lambda: self._append(self.spark.sql(self._keys_sql(job, batch, keys)), job.staging, staging=True),
                          self.STALL_SECONDS, f"fm {len(keys)} key(s) of range {batch.seq} of {job.target}")
        acct["reading"] = False

    def _narrow(self, job: _Job, batch: Batch, acct: dict) -> str:
        scratch = f"{job.manifest}_n{batch.seq}"
        self._drop(scratch)
        acct["reading"] = True
        self._guarded(lambda: self._append(self.spark.sql(self._narrow_sql(job, batch)), scratch),
                      self.STALL_SECONDS, f"fm keys of range {batch.seq} of {job.target}")
        acct["reading"] = False
        return scratch

    # ------------------------------------------------------------ verification
    def _content(self, job: _Job) -> str:
        """SQL for the hash recorded with a row, as binary: what its Merkle leaf
        says about its content. NULL for a table without a payload."""
        if not job.payload:
            return "CAST(NULL AS BINARY)"
        if not job.source_hash:
            return qi(self.hash_column)
        return f"try_to_binary({qi(job.source_hash)}, 'hex')" if job.hash_is_text else qi(job.source_hash)

    def _verify(self, job: _Job, batch: Batch) -> dict:
        """What Delta actually holds for this range, from one scan of the stored
        data: rows and bytes, the digests of its keys and of its rows, its
        Merkle root, and the key of every row whose stored bytes do not hash to
        the SHA-256 the source sent with it."""
        stg, k = qn(job.staging), qi(job.key)
        tree = self.merkle and batch.rows <= merkle.MAX_LEAVES
        if self.merkle and not tree:
            log.warning("%s range %d holds %s rows, more than one Merkle tree takes (%s): it is verified, but no root is "
                        "recorded for it and the table gets none", job.target, batch.seq, f"{batch.rows:,}",
                        f"{merkle.MAX_LEAVES:,}")
        columns = [f"{k} AS k", f"{self._length(job)} AS len_src", f"{self._content(job)} AS recorded"]
        checks = ""
        if job.payload:
            columns += [f"CAST(octet_length({qi(job.payload)}) AS BIGINT) AS len",
                        f"unhex(sha2({qi(job.payload)}, 256)) AS stored"]
            checks = (f", COALESCE(SUM(len), 0), {sums_sql('recorded')}, {sums_sql('stored')}, "
                      "collect_list(CASE WHEN recorded <=> stored THEN NULL ELSE "
                      "named_struct('k', CAST(k AS STRING), 'nohash', recorded IS NULL AND stored IS NOT NULL) END)")
        row = self._rows(f"""
            SELECT COUNT(*), {key_sums_sql('k', 'len_src')}, {row_sums_sql('k', 'len_src', 'recorded')},
                   hex({top_sql(leaf_sql('k', 'recorded')) if tree else 'CAST(NULL AS BINARY)'}){checks}
            FROM (SELECT {', '.join(columns)} FROM {stg} WHERE {batch.predicate})""")[0]
        rows, w = int(row[0]), merkle.WIDTH
        found = {"n": rows, "keys": merkle.dotted(row[1:1 + w]), "leaves": merkle.dotted(row[1 + w:1 + 2 * w]),
                 "merkle": merkle.sealed(rows, bytes.fromhex(row[1 + 2 * w]) if row[1 + 2 * w] else None).hex() if tree else None,
                 "bytes": 0, "bad": [], "src": "", "dbx": ""}
        if job.payload:
            at = 2 + 2 * w
            found.update(bytes=int(row[at]), src=merkle.dotted(row[at + 1:at + 5]), dbx=merkle.dotted(row[at + 5:at + 9]),
                         bad=list(row[at + 9] or []))
        return found

    def _held(self, job: _Job, seq: int) -> dict:
        with self._lock:
            return dict(self._held_keys.get(job.tag, {}).get(seq, {}))

    def _load_held(self, job: _Job) -> dict:
        """Documents currently set aside, per range: {seq: {key: (rows, bytes, key digest)}}."""
        latest: dict = {}
        for row in self._rows(f"SELECT * FROM {qn(self.quarantine_table)} "
                              f"WHERE run_id = {text(job.run_id)} AND tbl = {text(job.target)}"):
            row = row.asDict()
            if (row["seq"], row["k"]) not in latest or latest[(row["seq"], row["k"])]["ord"] < row["ord"]:
                latest[(row["seq"], row["k"])] = row
        held: dict = {}
        for (seq, key), row in latest.items():
            if row["status"] == "QUARANTINED":
                held.setdefault(seq, {})[key] = (int(row["n"] or 0), int(row["bytes"] or 0), row.get("keys"))
        with self._lock:
            self._held_keys[job.tag] = held
        return held

    def _mark(self, job: _Job, seq: int, items: dict, status: str, reasons: Optional[dict] = None) -> None:
        now = _dt.datetime.now(_dt.timezone.utc).replace(tzinfo=None)
        rows = [(job.run_id, job.target, seq, key, n, size, (reasons or {}).get(key), status, time.time_ns() + i, now, keys)
                for i, (key, (n, size, keys)) in enumerate(items.items())]
        if not rows:
            return
        self._append(self.spark.createDataFrame(rows, schema=QUARANTINE_SCHEMA), self.quarantine_table)
        with self._lock:
            held = self._held_keys.setdefault(job.tag, {}).setdefault(seq, {})
            for key, value in items.items():
                if status == "QUARANTINED":
                    held[key] = value
                else:
                    held.pop(key, None)

    def _expect(self, job: _Job, batch: Batch) -> tuple:
        """Rows, bytes and key digest staging must hold for a range to count as verified."""
        held = self._held(job, batch.seq) if self.on_bad == "quarantine" else {}
        rows = batch.rows - sum(value[0] for value in held.values())
        size = None if batch.bytes is None else batch.bytes - sum(value[1] for value in held.values())
        keys = batch.keys
        for value in held.values():  # the plan's keys, less the ones set aside on purpose
            keys = merkle.sub(keys, value[2]) if keys and value[2] else None
        return rows, size, keys

    @staticmethod
    def _matches(job: _Job, found: dict, rows: int, size: Optional[int], keys: Optional[str]) -> bool:
        return (not found["bad"] and found["n"] == rows
                and (not job.payload or size is None or found["bytes"] == size)
                and (keys is None or found["keys"] == keys))

    def _reconcile(self, job: _Job, ref: list, found: dict, flow: Aimd, acct: dict) -> tuple:
        """Make staging hold exactly what the source holds for this range, and
        ask the source for as little as possible while doing it.

        Wrong hashes: only those documents are read again. Wrong counts: one
        narrow read of the range (keys and lengths) tells whether the source
        changed or the landing went wrong; either way only the keys that differ
        are deleted and fetched. A document that is still wrong after its
        second read is set aside in fm_quarantine.
        """
        batch = ref[0]
        stg, k, seq = qn(job.staging), qi(job.key), batch.seq
        whole = batch.lo is None  # the NULL-key range has no keys to repair by
        before = self._held(job, seq)
        dirty = {row["k"] for row in found["bad"]}
        fetch, notes, scratch = set(dirty), [], None
        try:
            rows, size, keys = self._expect(job, batch)
            held_rows, held_bytes = sum(v[0] for v in before.values()), sum(v[1] for v in before.values())
            only_held = (self.on_bad == "fail" and before and not found["bad"] and None not in before
                         and found["n"] == rows - held_rows
                         and (not job.payload or size is None or found["bytes"] == size - held_bytes))
            if only_held:  # nothing is missing but the documents set aside earlier: try exactly those again
                dirty |= set(before)
                fetch |= set(before)
            elif not self._matches(job, {**found, "bad": []}, rows, size, keys):  # rows, bytes or keys differ
                scratch = self._narrow(job, batch, acct)
                now = qn(scratch)
                moved = int(self._scalar(f"""
                    SELECT COUNT(*) FROM (SELECT k, COUNT(*) AS c, SUM(b) AS b FROM {qn(job.manifest)} WHERE seq = {seq} GROUP BY k) m
                    FULL OUTER JOIN (SELECT k, COUNT(*) AS c, SUM(b) AS b FROM {now} GROUP BY k) n ON m.k <=> n.k
                    WHERE NOT (m.c <=> n.c AND m.b <=> n.b)"""))
                if moved:
                    if self.drift == "fail":
                        raise DriftError(
                            f"range {seq}: {moved:,} key(s) differ between the plan and the source now: the source changed "
                            "after planning. No payload was read again and staging keeps what was copied. Re-run with "
                            "drift='follow' to take the source as it is now")
                    batch = ref[0] = self._replan(job, batch, scratch)
                    notes.append(f"source changed in {moved:,} key(s): range re-planned")
                for row in self._rows(f"""
                        SELECT CAST(COALESCE(s.k, n.k) AS STRING) AS k, COALESCE(n.c, 0) AS want
                        FROM (SELECT {k} AS k, COUNT(*) AS c, SUM({self._length(job)}) AS b FROM {stg}
                              WHERE {batch.predicate} GROUP BY {k}) s
                        FULL OUTER JOIN (SELECT k, COUNT(*) AS c, SUM(b) AS b FROM {now} GROUP BY k) n ON s.k <=> n.k
                        WHERE NOT (s.c <=> n.c AND s.b <=> n.b) LIMIT {self.REPAIR_KEYS + 1}"""):
                    dirty.add(row["k"])
                    if row["want"]:
                        fetch.add(row["k"])
            if self.on_bad == "quarantine":  # set aside on purpose: not missing
                dirty -= set(before)
                fetch -= set(before)
            if whole or None in dirty or len(dirty) > self.REPAIR_KEYS:
                self._delete(job.staging, batch.predicate)
                self._new_generation(job, seq, "RESET", f"{len(dirty):,} or more keys differ")
                self._read(job, batch, None, flow, acct)
                notes.append("range read again")
            elif dirty:
                self._delete(job.staging, f"({batch.predicate}) AND {k} IN ({in_list(sorted(dirty), job.key_type)})")
                self._new_generation(job, seq, "REPAIR", f"{len(dirty):,} key(s)")
                if fetch:
                    self._read_keys(job, batch, sorted(fetch), flow, acct)
                notes.append(f"{len(dirty):,} key(s) repaired, {len(fetch):,} read again by key")
            found = self._verify(job, batch)
            still = {row["k"]: bool(row["nohash"]) for row in found["bad"]}
            if before:  # a document held earlier that is in staging and verifies now is no longer held
                present = {r[0] for r in self._rows(f"SELECT DISTINCT CAST({k} AS STRING) FROM {stg} WHERE ({batch.predicate}) "
                                                    f"AND {k} IN ({in_list(sorted(before), job.key_type)})")}
                back = {key: before[key] for key in present if key not in still}
                if back:
                    self._mark(job, seq, back, "RESOLVED")
                    notes.append(f"{len(back):,} held document(s) now verify")
            if still:  # read twice, wrong twice
                if whole or None in still:
                    raise IntegrityError(f"range {seq}: {len(still):,} row(s) without a key value do not match the source "
                                         "SHA-256 after a second read; they cannot be set aside one by one")
                wrong = in_list(sorted(still), job.key_type)
                # the length column when there is one, so the payloads are not read just to be measured
                size_of = self._length(job) if job.source_bytes else f"CAST(octet_length({qi(job.payload)}) AS BIGINT)"
                sizes = {r["k"]: (int(r["c"]), int(r["b"] or 0), merkle.dotted(r[3:3 + merkle.WIDTH])) for r in self._rows(
                    f"SELECT CAST({k} AS STRING) AS k, COUNT(*) AS c, SUM({size_of}) AS b, "
                    f"{key_sums_sql(k, self._length(job))} "
                    f"FROM {stg} WHERE ({batch.predicate}) AND {k} IN ({wrong}) GROUP BY {k}")}
                self._delete(job.staging, f"({batch.predicate}) AND {k} IN ({wrong})")
                self._mark(job, seq, {key: value for key, value in sizes.items() if key not in before}, "QUARANTINED",
                           {key: "the source sent no hash" if still[key] else "stored bytes do not hash to the source SHA-256"
                            for key in sizes})
                if self.on_bad == "fail":
                    raise IntegrityError(
                        f"range {seq}: {len(still):,} document(s) do not match the source SHA-256 after a second read: "
                        f"keys {', '.join(sorted(still)[:10])}{' ...' if len(still) > 10 else ''}. They are listed in "
                        "fm_quarantine and are not in staging; nothing is published while on_bad='fail'")
                found = self._verify(job, batch)
                notes.append(f"{len(still):,} document(s) set aside")
            rows, size, keys = self._expect(job, batch)
            if not self._matches(job, found, rows, size, keys):
                raise StillChanging(f"range {seq} holds {found['n']:,} rows / {found['bytes']:,} bytes after repair, expected "
                                    f"{rows:,} rows" + (f" / {size:,} bytes" if size is not None else "")
                                    + ": the source is changing while it is read")
            return batch, found, "; ".join(notes)
        finally:
            if scratch:
                self._drop(scratch)

    def _replan(self, job: _Job, batch: Batch, scratch: str) -> Batch:
        """Take the source's current keys of one range as its new plan."""
        with self._manifest_lock:
            self._delete(job.manifest, f"seq = {batch.seq}")
            self._append(self.spark.sql(f"SELECT k, b, CAST({batch.seq} AS INT) AS seq FROM {qn(scratch)}"), job.manifest)
        row = self._rows(f"SELECT COUNT(*), SUM(b), MAX(b), {key_sums_sql('k', 'b')} FROM {qn(scratch)}")[0]
        size = None if not job.source_bytes or row[1] is None else int(row[1])
        new = dataclasses.replace(batch, rows=int(row[0]), bytes=size, max_bytes=None if row[2] is None else int(row[2]),
                                  keys=merkle.dotted(row[3:3 + merkle.WIDTH]))
        self._event(job, "REPLAN", seq=batch.seq, predicate=batch.predicate, lo=batch.lo, hi=batch.hi, exp_rows=new.rows,
                    exp_bytes=new.bytes, exp_max=new.max_bytes, keys=new.keys,
                    detail=f"was {batch.rows:,} rows / {batch.bytes} bytes")
        return new

    def _copy_one(self, job: _Job, batch: Batch, resumed: bool, flow: Aimd, failed: int = 0) -> bool:
        ref = [batch]
        for attempt in range(1, self.max_attempts + 1):
            if flow.aborted:
                return False
            acct = {"read": 0, "reading": False, "landed": 0}
            streams, wrote, note = 0, 0.0, None
            try:
                if attempt == 1 and not resumed:  # nothing of this range can be in staging yet: one read
                    streams, wrote = self._read(job, ref[0], None, flow, acct)
                else:
                    # Rows may already be there, from an attempt whose outcome was never
                    # recorded or from pieces that landed before a read failed. They are
                    # kept. Only what the plan says is missing is read, in pieces that
                    # halve with every failure this range has had.
                    depth = min(self.MAX_SPLITS, failed + attempt - 1) if self.BISECT else 0
                    pieces = self._pieces(job, ref[0], depth)
                    for piece in pieces:
                        used, took = self._read(job, ref[0], piece, flow, acct)
                        streams, wrote = max(streams, used), wrote + took
                    note = f"read in {len(pieces)} piece(s)" if pieces else "found in staging; range not read again"
                found = self._verify(job, ref[0])
                if job.source_hash and found["n"] >= 5 and len(found["bad"]) == found["n"]:
                    raise ConfigError(f"every one of the {found['n']:,} rows in range {batch.seq} fails the hash comparison: "
                                      f"{job.source_hash} is not the SHA-256 of {job.payload} as this job reads it (binary, or "
                                      "hex text without a prefix). Fix the source column and start a new run_id")
                if not self._matches(job, found, *self._expect(job, ref[0])):
                    _, found, fixed = self._reconcile(job, ref, found, flow, acct)
                    note = "; ".join(x for x in (note, fixed) if x)
                if acct["landed"]:
                    flow.success(acct["landed"])
                self._verified(job, ref[0], found, attempt, wrote, streams, acct["read"], note)
                return True
            except SourceUnavailable:
                return False
            except Exception as exc:  # noqa: BLE001 - classified just below
                kind = classify(exc)
                if kind == "retry" and acct["reading"]:
                    flow.failure()
                detail = f"{kind}: {type(exc).__name__}: {str(exc)[:1500]}"
                self._event_safe(job, "FAILED", seq=batch.seq, attempt=attempt, secs=wrote, streams=streams,
                                 src_bytes=acct["read"], detail=detail)
                final = kind != "retry" or attempt == self.max_attempts
                if kind == "fatal":  # it would fail the same way for every range: ask the source for nothing more
                    flow.halt(f"range {batch.seq} failed in a way that would repeat for every range: {str(exc)[:300]}")
                log.warning("%s range %d attempt %d %s (%s)", job.target, batch.seq, attempt,
                            "failed" if final else "will retry", detail[:200])
                if final:
                    return False
                time.sleep(min(600.0, self.retry_seconds * 2 ** (attempt - 1)) * (0.5 + random.random()))
        return False

    def _verified(self, job, batch, found, attempt, secs, streams, read, detail) -> None:
        held = len(self._held(job, batch.seq)) if self.on_bad == "quarantine" else 0
        self._event(job, "VERIFIED", seq=batch.seq, attempt=attempt, rows=found["n"], bytes=found["bytes"], bad=0,
                    held=held, digest_src=found["src"], digest_dbx=found["dbx"], keys=found["keys"],
                    leaves=found["leaves"], merkle=found["merkle"], secs=secs, streams=streams, src_bytes=read,
                    detail=detail)
        rate = f"{found['bytes'] / 1e6 / secs:,.0f} MB/s" if secs and found["bytes"] else "-"
        log.info("%s range %d verified: %s rows, %.2f GB, %s, %d stream(s)%s", job.target, batch.seq,
                 f"{found['n']:,}", found["bytes"] / 1e9, rate, streams, f" ({detail})" if detail else "")

    def _run(self, job: _Job, todo: Sequence[Batch], resumed: bool, state: _State) -> Aimd:
        flow = Aimd(self.start_streams, self.max_streams, breaker=self.BREAKER, cooloff=self.COOLOFF_SECONDS,
                    max_trips=self.MAX_TRIPS)
        self.last_flow = flow
        with self._lock:
            self._resets.update({(job.tag, seq): n for seq, n in state.resets.items()})
            self._control_at = float("-inf")
        self._load_held(job)
        # One range arrives as one stream and would become one file. The session
        # setting splits it by row count; it is the form every table format honours.
        size, count, setting, previous = sum(b.bytes or 0 for b in todo), sum(b.rows for b in todo), "spark.sql.files.maxRecordsPerFile", None
        per_file = max(1, int(self.file_bytes * count / size)) if size and count else 0
        if per_file:
            try:
                previous = self.spark.conf.get(setting)
                self.spark.conf.set(setting, str(per_file))
            except Exception as exc:  # noqa: BLE001
                log.warning("could not set %s: %s", setting, exc)
                per_file = 0
        try:
            # More threads than streams: a thread that is verifying holds no stream,
            # so verification overlaps the next read instead of delaying it.
            with ThreadPoolExecutor(max_workers=2 * self.max_streams, thread_name_prefix="fm") as pool:
                list(pool.map(lambda b: self._copy_one(job, b, resumed, flow, state.failed.get(b.seq, 0)), todo))
        finally:
            if per_file:
                self.spark.conf.set(setting, previous if previous is not None else "0")
        if flow.aborted:
            self._event_safe(job, "ABORT", detail=flow.reason)
        return flow

    # ------------------------------------------------------- final gate, publish
    def _check_merkle(self) -> Optional[str]:
        """Spark and Python must build the same tree, or its roots prove nothing.
        Five leaves are enough to meet a node without a partner on two levels."""
        if not self.merkle or self._merkle_checked:
            return None
        self._merkle_checked = True
        try:
            got = self._scalar(f"SELECT hex({top_sql('leaf')}) FROM (SELECT unhex(sha2(CAST(v AS STRING), 256)) AS leaf "
                               "FROM VALUES (1), (2), (3), (4), (5) AS t(v))")
            want = merkle.top(sorted(hashlib.sha256(str(v).encode()).digest() for v in range(1, 6)))
            problem = None if got and bytes.fromhex(got) == want else "this runtime builds a different tree than expected"
        except Exception as exc:  # noqa: BLE001
            problem = f"this runtime cannot build the tree ({str(exc)[:200]})"
        if problem:
            self.merkle = False
            return f"no Merkle root will be recorded: {problem}. Every other check is unaffected"
        return None

    def _table_root(self, state: _State) -> str:
        roots = [(state.last.get(b.seq) or {}).get("merkle") for b in state.plan]
        if not self.merkle or not all(roots) or any(_event_of(state.last, b.seq) != "VERIFIED" for b in state.plan):
            return ""
        return merkle.table_root([bytes.fromhex(root) for root in roots]).hex()

    def _staged(self, job: _Job) -> str:
        """Every staged row by key, length and recorded payload hash; no payload is read."""
        return (f"(SELECT {qi(job.key)} AS k, {self._length(job)} AS len_src, {self._content(job)} AS recorded "
                f"FROM {qn(job.staging)})")

    def _final_gate(self, job: _Job, plan: Sequence[Batch], state: _State) -> tuple:
        """Does staging still hold exactly what was verified, range by range?

        Every range recorded a digest of its rows (key, length, payload hash)
        when it was verified, and digests add up. So one scan of the staged
        keys, lengths and hashes answers for the whole table, with no join and
        no payload read. Only when the answer is no are the ranges looked at
        one by one. Returns the problems and the ranges that hold them.
        """
        stg, k, w = qn(job.staging), qi(job.key), merkle.WIDTH
        done = [state.last[b.seq] for b in plan]
        problems, affected, cap = [], set(), 10_000
        accounted = sum(int(r["rows"]) for r in done)
        if all(r.get("leaves") for r in done):
            row = self._rows(f"SELECT COUNT(*), {row_sums_sql('k', 'len_src', 'recorded')} FROM {self._staged(job)}")[0]
            held, same = int(row[0]), merkle.dotted(row[1:1 + w]) == merkle.add([r["leaves"] for r in done])
            if held == accounted and same:
                return [], set()
            problems.append(f"staging holds {held:,} rows and the verified ranges account for {accounted:,}"
                            + ("" if same else "; its keys, lengths or payload hashes are not the verified ones"))
        else:  # ranges verified by a version that recorded no digests
            held = int(self._scalar(f"SELECT COUNT(*) FROM {stg}"))
            if held != accounted:
                problems.append(f"staging holds {held:,} rows but the verified ranges account for {accounted:,}")

        # Something differs (or cannot be told from digests): find the keys, and through them the ranges.
        diffs = self._rows(f"""
            SELECT CAST(COALESCE(m.k, s.k) AS STRING) AS k, m.seq AS seq, COALESCE(m.c, 0) AS want, COALESCE(s.c, 0) AS have
            FROM (SELECT k, MIN(seq) AS seq, COUNT(*) AS c FROM {qn(job.manifest)} GROUP BY k) m
            FULL OUTER JOIN (SELECT {k} AS k, COUNT(*) AS c FROM {stg} GROUP BY {k}) s ON m.k <=> s.k
            WHERE COALESCE(m.c, 0) <> COALESCE(s.c, 0) LIMIT {cap + 1}""")
        aside = {}
        if self.on_bad == "quarantine":
            for held_keys in self._load_held(job).values():
                aside.update({key: value[0] for key, value in held_keys.items()})
        unexplained = [d for d in diffs if not (d["k"] in aside and d["have"] == d["want"] - aside[d["k"]])]
        if unexplained:
            problems.append("keys differ from the plan: " + ", ".join(
                f"{d['k']} expected {d['want']}x found {d['have']}x" for d in unexplained[:5])
                + (f" and {len(unexplained) - 5:,} more" if len(unexplained) > 5 else ""))
            affected |= {int(d["seq"]) for d in unexplained if d["seq"] is not None}
            strays = [d["k"] for d in unexplained if d["seq"] is None]
            if strays:
                located, lost = self._locate(job.key_type, plan, strays)
                affected |= located
                if lost:
                    problems.append(f"{len(lost):,} key(s) in staging lie outside every planned range, for example "
                                    f"{', '.join(str(x) for x in lost[:5])}: something else wrote to {job.staging}; remove them by hand")
        elif problems:  # the keys agree, so a hash or a length changed: compare each range with what it recorded
            actual = {int(r[0]): (int(r[1]), merkle.dotted(r[2:2 + w])) for r in self._rows(f"""
                SELECT m.seq, COUNT(*), {row_sums_sql('s.k', 's.len_src', 's.recorded')}
                FROM {self._staged(job)} s JOIN (SELECT DISTINCT k, seq FROM {qn(job.manifest)}) m ON s.k <=> m.k
                GROUP BY m.seq""")}
            for batch, was in zip(plan, done):
                rows, leaves = actual.get(batch.seq, (0, merkle.ZERO))
                if rows != int(was["rows"]) or (was.get("leaves") and leaves != was["leaves"]):
                    affected.add(batch.seq)
        return problems, affected

    def _locate(self, key_type: str, plan: Sequence[Batch], keys: Sequence[Optional[str]]) -> tuple:
        """The ranges that given keys fall into, and the keys that fall into none."""
        from pyspark.sql import functions as F

        located, lost = set(), []
        null_range = next((b.seq for b in plan if b.lo is None), None)
        if None in keys:
            if null_range is not None:
                located.add(null_range)
            else:
                lost.append(None)
        real, lows = [x for x in keys if x is not None], [(b.seq, b.lo) for b in plan if b.lo is not None]
        if not real:
            return located, lost
        if not lows:
            return located, lost + real
        kt, last = key_type, max((b for b in plan if b.lo is not None), key=lambda b: b.seq)
        if is_timestamp(kt):  # the last range ends just below the next whole millisecond
            beyond = f"CAST(k AS {kt}) >= CAST({text(next_millisecond(last.hi))} AS {kt})"
        else:
            beyond = f"CAST(k AS {kt}) > CAST({text(last.hi)} AS {kt})"
        ranges = self.spark.createDataFrame(lows, "seq INT, lo STRING")
        stray = self.spark.createDataFrame([(x,) for x in real], "k STRING").withColumn("beyond", F.expr(beyond))
        hits = (stray.join(F.broadcast(ranges), F.expr(f"CAST(k AS {kt}) >= CAST(lo AS {kt})"), "left")
                .groupBy("k", "beyond").agg(F.max("seq").alias("seq")).collect())
        for hit in hits:
            if hit["seq"] is None or hit["beyond"]:
                lost.append(hit["k"])
            else:
                located.add(int(hit["seq"]))
        return located, lost

    def _publish(self, job: _Job, root: str = "") -> None:
        if job.append:
            stg, tgt, k = qn(job.staging), qn(job.target), qi(job.key)
            rows = int(self._scalar(f"SELECT COUNT(*) FROM {stg}"))
            there = int(self._scalar(f"SELECT COUNT(*) FROM {tgt} t LEFT SEMI JOIN (SELECT DISTINCT {k} AS k FROM {stg}) s "
                                     f"ON t.{k} <=> s.k"))
            if rows and there == rows:
                log.info("%s: the %s rows of this tail load are already in the target", job.target, f"{rows:,}")
            elif there:
                raise ConfigError(f"{there:,} row(s) in {job.target} already carry keys of this tail load; nothing was appended")
            else:  # one commit: all of the tail or none of it
                self._append(self.spark.table(stg), job.target, txn=(f"fm:{job.tag}:append", 1))
            return
        marks = {"fm.run_id": job.run_id, "fm.source": job.source, **({"fm.merkle_root": root} if root else {})}
        self.spark.sql(f"ALTER TABLE {qn(job.staging)} SET TBLPROPERTIES "
                       f"({', '.join(f'{text(name)} = {text(value)}' for name, value in marks.items())})")
        if not self._exists(job.target):
            self._rename(job.staging, job.target)
            return
        aside = f"{job.target}_replaced_{time.strftime('%Y%m%d%H%M%S')}"
        self._rename(job.target, aside)
        try:
            self._rename(job.staging, job.target)
        except Exception:
            self._rename(aside, job.target)  # put the old table back before failing
            raise
        log.info("%s: previous table kept as %s", job.target, aside)

    def _finishing(self, job: _Job) -> list:
        """Statements the operator wants run on the published table (owner,
        constraints, comments, statistics). The table is already published, so a
        statement that fails is reported, not raised."""
        failed = []
        statements = self.after_publish if job.after_publish is None else list(job.after_publish)
        for statement in statements:
            sql = statement.replace("{table}", qn(job.target))
            try:
                self.spark.sql(sql)
            except Exception as exc:  # noqa: BLE001
                failed.append(f"after_publish failed: {sql[:120]}: {str(exc)[:200]}")
        if statements:
            self._event_safe(job, "FINISH", detail=json.dumps({"statements": len(statements), "failed": failed}))
        return failed

    def _migrate(self, job: _Job, state: _State, result: Result, started: float, publish: bool, replace: bool,
                 dry_run: bool) -> Result:
        exists = self._exists(job.target)
        if job.append:
            if not exists:
                raise ConfigError(f"append=True needs an existing table, and {job.target} does not exist")
            if state.published:
                return self._finish(job, result, state, "PUBLISHED", started, "already appended; nothing to do")
        elif exists:
            if self._prop(job.target, "fm.run_id") == job.run_id:
                if not state.published:  # the rename happened but the event was never written
                    self._event(job, "PUBLISHED", detail="recovered: target already carries this run id")
                return self._finish(job, result, state, "PUBLISHED", started, "already published; nothing to do")
            if not replace:
                raise ConfigError(f"{job.target} already exists; pass replace=True to swap it at publish time, "
                                  "or append=True to add the rows above its largest key")
        elif state.published:
            raise ConfigError(f"run {job.run_id} was published but {job.target} is gone; use a new run_id")

        if state.fingerprint is None:
            self._event(job, "RUN", detail=job.fingerprint, predicate=job.snapshot)
        elif state.fingerprint != job.fingerprint:
            raise ConfigError(f"run_id {job.run_id!r} was started with different settings or a different source "
                              f"schema for {job.target}; use a new run_id")

        if self.preflight and not dry_run:
            self._check_rights(job, replace)
        resumed = bool(state.plan)
        if not state.plan and state.scanned != 0:
            self._plan(job, state.scanned)
            state = self._state(job)
        plan = state.plan
        if not plan and not self.allow_empty:
            if job.append:  # for a tail load this is the normal end of a cutover, not a sign of missing grants
                return self._finish(job, result, state, "EMPTY", started,
                                    "the source holds no rows for this tail (nothing above the target's largest key, "
                                    "or nothing that matches the snapshot given): nothing was added")
            return self._finish(job, result, state, "EMPTY", started,
                                "the source returned no rows, so nothing was published; check the grants and the "
                                "snapshot predicate, or pass allow_empty=True if an empty table is right")
        if dry_run:
            return self._finish(job, result, state, "PLANNED", started)

        todo = [b for b in plan if _event_of(state.last, b.seq) != "VERIFIED"]
        if self.drift == "fail":  # a range the source changed stays blocked; asking again would only load the source
            todo = [b for b in todo if not ((state.last.get(b.seq) or {}).get("detail") or "").startswith("drift")]
        if self.preflight:
            result.warnings += self._preflight(job, plan, todo)
        self._ensure_staging(job)
        result.warnings += [w for w in [self._check_merkle()] if w]
        # Payloads are written as they arrive and read back to be hashed (and
        # once more by a tail load's append): both need settings that fit the
        # largest document, for the length of this run.
        wanted = self._document_settings(job, plan)
        with self._settings(wanted) as applied:
            refused = sorted(set(wanted) - set(applied))
            if refused:
                result.warnings.append(
                    f"this compute did not accept {', '.join(f'{name}={wanted[name]}' for name in refused)}: writing or "
                    "reading back large documents may fail. Set them in the cluster's Spark config "
                    "(resources/migration_job.yml shows how)")
            reader = "spark.sql.parquet.columnarReaderBatchSize"
            if reader in wanted and reader not in refused:
                log.info("%s: stored payloads are read back %s row(s) per batch", job.target, wanted[reader])
            return self._copy_and_publish(job, state, result, started, publish, plan, todo, resumed)

    def _copy_and_publish(self, job: _Job, state: _State, result: Result, started: float, publish: bool,
                          plan: Sequence[Batch], todo: Sequence[Batch], resumed: bool) -> Result:
        stopped, canary_note = "", ""
        if todo:
            log.info("%s: %d of %d ranges to do%s", job.target, len(todo), len(plan), " (resuming)" if resumed else "")
            # Only when staging already holds rows can part of a range be there; an
            # empty staging table (a first run, or one that follows a dry run) means
            # every range is read in one go, without asking what is missing.
            landed = bool(self._rows(f"SELECT 1 FROM {qn(job.staging)} LIMIT 1"))
            canary = self._canary(job, todo)
            if canary is not None:
                size = (canary.max_bytes or 0) / 1024**2
                log.info("%s: range %d holds the largest document (%.0f MB); it is copied and verified first, alone",
                         job.target, canary.seq, size)
                flow = self._run(job, [canary], landed, state)
                state = self._state(job)
                if _event_of(state.last, canary.seq) == "VERIFIED":
                    todo = [b for b in todo if b.seq != canary.seq]
                else:  # the rest would be read for a table that cannot be finished as things are
                    stopped = flow.reason if flow.aborted else ""
                    # Say what happened, not why: the same range fails when the compute cannot
                    # take the document and when the source is down, and only the recorded
                    # error tells the two apart.
                    error = (state.last.get(canary.seq) or {}).get("detail") or ""
                    outcome = f"it failed ({error[:200]})" if error and not stopped else "it is not done"
                    canary_note = (f"range {canary.seq} holds the largest document ({size:,.1f} MB) and is copied "
                                   f"first; {outcome}, so no other range was read")
                    todo = []
            if todo:
                flow = self._run(job, todo, landed, state)
                stopped = flow.reason if flow.aborted else ""
                state = self._state(job)
            plan = state.plan

        pending = [b for b in plan if _event_of(state.last, b.seq) != "VERIFIED"]
        if pending:
            details = [(b.seq, (state.last.get(b.seq) or {}).get("detail") or "not run") for b in pending]
            result.failures = [f"range {seq}: {detail}" for seq, detail in details]
            drifted = sum(detail.startswith("drift") for _, detail in details)
            unverified = sum(detail.startswith("integrity") for _, detail in details)
            notes = []
            if canary_note:
                notes.append(canary_note)
            if stopped:
                notes.append(stopped)
            if drifted:
                notes.append(f"the source changed in {drifted} range(s) after planning; they were not read again. "
                             "Re-run with drift='follow' to take the source as it is now")
            if unverified:
                notes.append(f"{unverified} range(s) hold documents that do not match the source hash (see fm_quarantine). "
                             "A re-run reads only those documents again; on_bad='quarantine' publishes without them")
            notes.append("re-run with the same run_id to continue")
            return self._finish(job, result, state, "INCOMPLETE", started, "; ".join(notes))

        problems, affected = self._final_gate(job, plan, state)
        if problems:
            for seq in sorted(affected):
                self._event(job, "INVALID", seq=seq, detail="; ".join(problems)[:1000])
            state = self._state(job)
            result.failures = problems
            note = (f"{len(affected)} range(s) invalidated; re-run with the same run_id to repair them by key" if affected
                    else "nothing was published and no range could be blamed: staging needs a look")
            return self._finish(job, result, state, "GATE_FAILED", started, note)
        if not publish:
            return self._finish(job, result, state, "VERIFIED", started, f"left in {job.staging}")

        self._publish(job, self._table_root(state))
        self._event(job, "PUBLISHED")
        if job.append:  # after the event, so a crash here cannot cause the tail to be read again
            self._drop(job.staging)
        result.warnings += self._finishing(job)
        result = self._finish(job, result, self._state(job), "PUBLISHED", started)
        self._event_safe(job, "REPORT", detail=json.dumps(result.report()))
        if self.report_dir:
            from . import checks

            problem = checks.write_report(self.report_dir, f"{job.run_id}__{parts(job.target, 3)[2]}", result.report())
            if problem:
                result.warnings.append(problem)
                log.warning("%s: %s", job.target, problem)
        return result

    def _finish(self, job: _Job, result: Result, state: _State, status: str, started: float, note: str = "") -> Result:
        done = [state.last[b.seq] for b in state.plan if _event_of(state.last, b.seq) == "VERIFIED"]
        result.status, result.note = status, note
        result.batches, result.verified = len(state.plan), len(done)
        result.rows = sum(int(r["rows"] or 0) for r in done)
        result.bytes = sum(int(r["bytes"] or 0) for r in done)
        result.quarantined = sum(int(r.get("held") or 0) for r in done)
        result.read_bytes, result.replanned = state.read_bytes, state.replans
        result.merkle_root = self._table_root(state) if state.plan and len(done) == len(state.plan) else ""
        if self.merkle and status in ("PUBLISHED", "VERIFIED") and state.plan and not result.merkle_root:
            large = [b.seq for b in state.plan if b.rows > merkle.MAX_LEAVES]
            why = (f"range(s) {', '.join(str(seq) for seq in large[:5])} hold more than {merkle.MAX_LEAVES:,} rows"
                   if large else "some ranges were verified without a tree (merkle was off, or an earlier version ran them)")
            warning = f"no Merkle root was recorded: {why}. prove() is not available; every other check passed"
            if warning not in result.warnings:
                result.warnings.append(warning)
        result.digest_src = merkle.add([r["digest_src"] for r in done], 4) if any(r["digest_src"] for r in done) else ""
        result.digest_dbx = merkle.add([r["digest_dbx"] for r in done], 4) if any(r["digest_dbx"] for r in done) else ""
        result.seconds = time.monotonic() - started
        (log.info if result.ok else log.error)("%s", result.summary())
        return result


def _event_of(last: dict, seq: int) -> Optional[str]:
    row = last.get(seq)
    return row["event"] if row else None


def _active_spark() -> Any:
    from pyspark.sql import SparkSession

    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
