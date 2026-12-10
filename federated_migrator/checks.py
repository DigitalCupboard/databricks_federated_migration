"""Checks around a finished copy, for the day of the cutover.

  spot_check   reads a sample of rows again by key, without payload and hash,
               and compares every other column with the copy
  signoff      one report for the decision: what the runs recorded, what
               compare() finds now, the spot check, and a verdict
  write_report keeps a report as a file that is never overwritten

None of them changes a table. What they ask of SQL Server is said with each.
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import os
import re
from typing import Any, Optional

from .sql import ConfigError, check_key_type, in_list, parts, qi, qn, text

log = logging.getLogger("federated_migrator")

DIFFERENCES = ("missing_in_target", "gone_from_source", "count_differs", "size_changed", "changed_in_place")


def write_report(directory: str, name: str, payload: dict) -> Optional[str]:
    """Write `payload` as JSON into `directory`, never over an existing file
    (a second report of the same name gets a number). Returns None, or what
    went wrong: a report that cannot be written must not undo a publish."""
    try:
        os.makedirs(directory, exist_ok=True)
        safe = re.sub(r"[^A-Za-z0-9._-]+", "_", name).strip("._")[:150] or "report"
        for n in range(1000):
            path = os.path.join(directory, f"{safe}{f'.{n}' if n else ''}.json")
            if os.path.exists(path):
                continue
            with open(path, "w", encoding="utf-8") as handle:
                json.dump(payload, handle, indent=2, sort_keys=True, default=str)
            log.info("report written to %s", path)
            return None
        return f"the report could not be written: {directory} already holds 1000 reports named {safe}"
    except OSError as exc:
        return f"the report could not be written to {directory}: {exc}"


def _same(a: Any, b: Any) -> bool:
    """Are two values, as Spark handed them to Python, the same value?
    NaN equals NaN here (it does in the tables), and binary compares by content."""
    if isinstance(a, (bytearray, memoryview)):
        a = bytes(a)
    if isinstance(b, (bytearray, memoryview)):
        b = bytes(b)
    if isinstance(a, float) and isinstance(b, float) and a != a and b != b:
        return True
    return a == b


def spot_check(m: Any, source: str, key: str, *, target: Optional[str] = None, payload: Optional[str] = None,
               source_hash: Optional[str] = None, source_bytes: Optional[str] = None, snapshot: Optional[str] = None,
               sample: int = 200, seed: int = 1) -> dict:
    """Compare the columns the hash does not cover, on a sample.

    The migration proves every payload against the source's SHA-256. The other
    columns (dates, names, flags) are covered by row and key counts only. This
    reads `sample` rows again from the source BY KEY, leaving out the payload
    and the hash column (so SQL Server neither reads nor hashes a document),
    and compares each remaining column with the copy.

    Cost on SQL Server: one read of up to `sample` rows by key, narrow columns.

    A difference means the row changed on the source after it was copied, or
    landed wrong. Agreement does not prove the type mapping itself (both sides
    come through the same mapping): look at one known row for that.
    """
    del source_bytes  # accepted so the arguments of migrate() can be passed as they are; the length is a normal column here
    source = ".".join(parts(source, 3))
    target = m._target(source, target)
    spark = m.spark
    in_target = {f.name.lower(): (f.name, f.dataType.simpleString()) for f in spark.table(qn(target)).schema.fields}
    skipped = {name.lower() for name in (payload, source_hash) if name}
    columns = [f.name for f in spark.table(qn(source)).schema.fields
               if f.name.lower() in in_target and f.name.lower() not in skipped]
    if key.lower() not in in_target or key.lower() not in {c.lower() for c in columns}:
        raise ConfigError(f"key column {key!r} must be in both {source} and {target}")
    key_name, key_type = in_target[key.lower()]
    check_key_type(key_type)
    k = qi(key_name)
    sample = max(1, min(int(sample), 1000))
    # Keys chosen by a hash, so the same seed gives the same sample, and taken as a
    # top-N: the copy's keys are scanned once and never sorted or grouped as a whole.
    # Keys that occur more than once are left out (a row cannot be matched by key
    # then); the last key of a full list may have a twin beyond the limit and goes too.
    limit = 2 * sample
    ordered = [r[0] for r in m._rows(
        f"SELECT CAST({k} AS STRING) FROM {qn(target)}{m._where_of(snapshot, f'{k} IS NOT NULL')} "
        f"ORDER BY xxhash64({k}, {int(seed)}), {k} LIMIT {limit}")]
    if len(ordered) == limit:
        ordered = [key_text for key_text in ordered if key_text != ordered[-1]]
    seen: dict = {}
    for key_text in ordered:
        seen[key_text] = seen.get(key_text, 0) + 1
    keys = [key_text for key_text, n in seen.items() if n == 1][:sample]
    out = {"target": target, "source": source, "sampled": len(keys), "columns": columns, "skipped": sorted(skipped),
           "identical": 0, "gone_from_source": [], "duplicated_in_source": [], "differing": {}, "ok": True}
    if not keys:
        return out
    wanted = in_list(keys, key_type)
    # Aliased, so both sides answer under the same names whatever the letter case in each table.
    select = ", ".join(f"{qi(c)} AS {qi(c)}" for c in columns)
    by_key_source: dict = {}
    for row in m._rows(f"/* fm:spot */ SELECT CAST({k} AS STRING) AS fm_k, {select} FROM {qn(source)}{m._hint(1000)}"
                       + m._where_of(snapshot, f"{k} IN ({wanted})")):
        by_key_source.setdefault(row["fm_k"], []).append(row)
    copies = {row["fm_k"]: row for row in m._rows(
        f"SELECT CAST({k} AS STRING) AS fm_k, {select} FROM {qn(target)} WHERE {k} IN ({wanted})")}
    for key_text in keys:
        rows, copy = by_key_source.get(key_text, []), copies.get(key_text)
        if copy is None:  # it was in the copy a moment ago: the table is being changed while it is checked
            out["differing"].setdefault("(row no longer in the copy)", []).append(key_text)
        elif not rows:
            out["gone_from_source"].append(key_text)
        elif len(rows) > 1:
            out["duplicated_in_source"].append(key_text)
        else:
            different = [c for c in columns if not _same(rows[0][c], copy[c])]
            for column in different:
                out["differing"].setdefault(column, []).append(key_text)
            out["identical"] += not different
    out["ok"] = out["identical"] == len(keys)
    return out


def signoff(m: Any, source: str, key: str, *, target: Optional[str] = None, source_bytes: Optional[str] = None,
            payload: Optional[str] = None, source_hash: Optional[str] = None, change_marker: Optional[str] = None,
            snapshot: Optional[str] = None, sample: int = 200, require_valid: bool = False) -> dict:
    """The evidence for a cutover decision, in one place.

    Gathers what every published run recorded for the target (rows, bytes,
    digests, Merkle root, read ratio), what is held in quarantine, what
    compare() finds between source and copy NOW, and a spot check of the
    columns the hash does not cover. `ready` is True only when there is a
    published run, nothing differs, nothing is held and the spot check agrees.

    What validate() found is part of the report. It decides the verdict only
    with `require_valid`: then every published run must be validated to its
    last range and every document must have passed. Without it a broken
    document is reported and the copy is still READY, because the copy is
    exact: the document was broken in the source.

    Cost on SQL Server: one narrow pass (key, length and, with `change_marker`,
    the marker) plus the spot check's rows by key. No payload is read.

    Run it after writes to the source have stopped and the last tail load is
    in; with `report_dir` set, the report is also kept as a file.
    """
    source = ".".join(parts(source, 3))
    target = m._target(source, target)
    m._ensure_log()
    runs, published = [], set()
    for row in m._rows(f"SELECT run_id, event, detail, ts FROM {qn(m.log_table)} WHERE tbl = {text(target)} "
                       "AND event IN ('PUBLISHED', 'REPORT') ORDER BY ord"):
        published.add(row["run_id"])
        if row["event"] == "REPORT":
            try:
                report = json.loads(row["detail"] or "{}")
            except ValueError:
                report = {}
            keep = ("run_id", "status", "rows", "bytes", "batches", "verified", "digest_src", "digest_dbx",
                    "merkle_root", "read_ratio", "quarantined", "replanned")
            runs.append({**{name: report.get(name) for name in keep}, "run_id": row["run_id"], "at": str(row["ts"])})
    latest: dict = {}
    for row in m._rows(f"SELECT run_id, seq, k, status, ord FROM {qn(m.quarantine_table)} WHERE tbl = {text(target)}"):
        slot = (row["run_id"], row["seq"], row["k"])
        if slot not in latest or latest[slot][1] < row["ord"]:
            latest[slot] = (row["status"], row["ord"])
    held = sum(1 for status, _ in latest.values() if status == "QUARANTINED")

    differences = m.compare(source, key, target=target, source_bytes=source_bytes, snapshot=snapshot,
                            change_marker=change_marker)
    spot = spot_check(m, source, key, target=target, payload=payload, source_hash=source_hash, snapshot=snapshot,
                      sample=sample) if sample else None

    from . import validation

    validated = validation.summary(m, target, published)
    reasons = []
    if not published:
        reasons.append(f"no published run of {target} is in {m.log_table}")
    if require_valid and not (validated and validated["ok"]):
        if not validated or not validated["complete"]:
            reasons.append("the documents are not validated to the last range of every published run (validate())")
        else:
            reasons.append(f"validation has findings: {validated['counts']}")
    differing = {kind: differences[kind] for kind in DIFFERENCES if differences.get(kind)}
    if differing:
        reasons.append("source and copy differ: " + ", ".join(f"{n:,} {kind}" for kind, n in differing.items()))
    if held:
        reasons.append(f"{held:,} document(s) are held in fm_quarantine")
    if spot is not None and not spot["ok"]:
        reasons.append(f"the spot check found differences in {len(spot['differing'])} column(s), "
                       f"{len(spot['gone_from_source'])} sampled row(s) gone from the source")
    if not change_marker:
        reasons_note = "no change marker was given: a document replaced by one of the same length would not be noticed"
    else:
        reasons_note = ""
    report = {
        "target": target, "source": source, "ready": not reasons, "reasons": reasons, "note": reasons_note,
        "generated_at": _dt.datetime.now(_dt.timezone.utc).isoformat(timespec="seconds"),
        "runs": runs, "quarantined": held, "compare": differences, "spot_check": spot, "validation": validated,
    }
    report["text"] = _signoff_text(report)
    if m.report_dir:
        stamp = _dt.datetime.now(_dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        problem = write_report(m.report_dir, f"signoff__{parts(target, 3)[2]}__{stamp}", report)
        if problem:
            log.warning("%s", problem)
    (log.info if report["ready"] else log.warning)("%s", report["text"])
    return report


def _signoff_text(report: dict) -> str:
    compare, spot = report["compare"], report["spot_check"]
    lines = [
        f"Sign-off for {report['target']}  (source {report['source']}, {report['generated_at']})",
        f"  verdict     {'READY' if report['ready'] else 'NOT READY'}",
    ]
    lines += [f"  because     {reason}" for reason in report["reasons"]]
    lines.append(f"  rows        source {compare['source_rows']:,}   copy {compare['target_rows']:,}")
    kinds = ", ".join(f"{compare.get(kind, 0):,} {kind}" for kind in DIFFERENCES if kind in compare)
    lines.append(f"  compare     {kinds}")
    if spot is not None:
        lines.append(f"  spot check  {spot['identical']:,} of {spot['sampled']:,} sampled rows identical in "
                     f"{len(spot['columns'])} column(s)" + (f"; differing: {', '.join(spot['differing'])}" if spot["differing"] else ""))
    lines.append(f"  quarantine  {report['quarantined']:,} document(s) held")
    validated = report.get("validation")
    if not validated:
        lines.append("  validation  not run (validate() checks the documents as archives, as XML and against an XSD)")
    else:
        done = sum(run["validated"] for run in validated["runs"].values())
        planned = sum(run["ranges"] for run in validated["runs"].values())
        lines.append(f"  validation  {validated['documents']:,} document(s) in {done:,} of {planned:,} range(s): "
                     f"{validated['counts']}")
    for run in report["runs"]:
        lines.append(f"  run         {run['run_id']}: {run.get('rows') or 0:,} rows, {run.get('bytes') or 0:,} bytes, "
                     f"read ratio {run.get('read_ratio')}, {run.get('at')}")
        if run.get("merkle_root"):
            lines.append(f"    merkle    {run['merkle_root']}")
        if run.get("digest_dbx"):
            lines.append(f"    digest    {run['digest_dbx']}")
    if report["note"]:
        lines.append(f"  note        {report['note']}")
    return "\n".join(lines)
