"""Planning: one narrow pass over the source, then everything else is local.

The pass reads two things per row, the split key and (when the table has
one) the payload length the source reports. That is a few bytes per row and
never the payload itself. From it the planner cuts the key space into ranges
of equal *bytes*, records how many rows and bytes each range must contain
and a digest of its keys, and stores every key together with the number of
its range. Those
expectations are what every range is later checked against, so no COUNT(*)
is ever sent to the source.

The pass and the cutting are separate steps. If the run stops between them,
the cutting is repeated from the keys already landed; SQL Server is not
scanned a second time.
"""

from __future__ import annotations

import dataclasses
import math
from dataclasses import dataclass
from typing import Any, Optional

from .merkle import ZERO, WIDTH, dotted, key_sums_sql
from .sql import is_timestamp, key_literal, next_millisecond, qi, qn

MIN_ROW_WEIGHT = 1024  # bytes charged per row even when its payload is empty
ROWS_PER_PARTITION = 2_000_000  # manifest rows sorted together when cutting ranges


@dataclass(frozen=True)
class Batch:
    seq: int
    predicate: str  # on the key column; valid on the source and on staging
    rows: int  # expected, from the manifest
    bytes: Optional[int]  # expected payload bytes; None without a length column
    lo: Optional[str] = None  # smallest key of the range when it was planned; None for the NULL-key range
    hi: Optional[str] = None  # largest key of the range when it was planned
    max_bytes: Optional[int] = None  # largest single payload in the range
    keys: Optional[str] = None  # digest of the range's keys and lengths (see merkle.py)

    def on(self, key: str, column: str) -> str:
        """The predicate written for another column name (the manifest's `k`)."""
        return self.predicate.replace(qi(key), column)


def scan_source(migrator: Any, *, source: str, key: str, bytes_col: Optional[str],
                snapshot: Optional[str], raw: str, hint: str = "", marker_col: Optional[str] = None) -> int:
    """The one narrow pass: (key, payload length) of every row, landed locally.
    With `marker_col` (compare() only) the row's change marker comes along as m."""
    spark = migrator.spark
    length = f"CAST({qi(bytes_col)} AS BIGINT)" if bytes_col else "CAST(NULL AS BIGINT)"
    marker = f", {qi(marker_col)} AS m" if marker_col else ""
    where = f" WHERE {snapshot}" if snapshot else ""
    migrator._drop(raw)
    migrator._append(spark.sql(f"/* fm:plan */ SELECT {qi(key)} AS k, {length} AS b{marker} FROM {qn(source)}{hint}{where}"), raw)
    return int(spark.sql(f"SELECT COUNT(*) FROM {qn(raw)}").collect()[0][0])


def row_weight(target: int, max_rows: Optional[int]) -> int:
    """Bytes charged per row when ranges are cut by bytes. Never below
    MIN_ROW_WEIGHT, and high enough that a range of `target` bytes cannot hold
    more than `max_rows` rows: with 4 GiB ranges and trees of 1,048,576 leaves
    that is 4,096 bytes, so a table of small documents is cut by rows in
    effect and every range still gets its Merkle tree."""
    if not max_rows:
        return MIN_ROW_WEIGHT
    return max(MIN_ROW_WEIGHT, -(-int(target) // int(max_rows)))


def cut_manifest(migrator: Any, *, raw: str, manifest: str, key: str, key_type: str,
                 by_bytes: bool, target: int, max_rows: Optional[int] = None) -> tuple[list[Batch], dict]:
    """Cut the landed keys into consecutive ranges of about `target` bytes (or
    rows) and write the manifest: one row per source row with its key, length
    and range number. Rows that share a key value always land in the same
    range. With `max_rows`, no range holds more rows than that (rows that
    share one key value excepted). Reads nothing from the source.

    The rows are range-partitioned first so that no single sort has to hold the
    whole table; the partition number is stored because range partitioning
    samples its input and would give different partitions the second time.
    """
    from pyspark.sql import functions as F

    spark, k = migrator.spark, qi(key)
    ranged, indexed = manifest + "_p", manifest + "_i"
    for table in (ranged, indexed, manifest):
        migrator._drop(table)
    rows = int(spark.sql(f"SELECT COUNT(*) FROM {qn(raw)}").collect()[0][0])
    n_parts = max(1, min(512, math.ceil(rows / ROWS_PER_PARTITION)))
    migrator._append(spark.table(qn(raw)).repartitionByRange(n_parts, "k")
                     .select("k", "b", F.spark_partition_id().alias("pid")), ranged)

    if not by_bytes and max_rows:
        target = min(int(target), int(max_rows))
    weight = f"GREATEST(COALESCE(b, 0), {row_weight(target, max_rows)})" if by_bytes else "1"
    totals = spark.sql(
        f"SELECT pid, SUM({weight}) AS w FROM {qn(ranged)} WHERE k IS NOT NULL GROUP BY pid ORDER BY MIN(k)"
    ).collect()
    batches: list[Batch] = []
    if totals:
        offsets, running = [], 0
        for row in totals:  # weight of everything in earlier partitions
            offsets.append(f"({row['pid']}, {running})")
            running += int(row["w"])
        # The default window frame includes every row with the same key, so
        # equal keys get the same running total and therefore the same range.
        migrator._append(spark.sql(f"""
            SELECT m.k, m.b,
                   CAST((o.off + SUM({weight}) OVER (PARTITION BY m.pid ORDER BY m.k) - 1) DIV {int(target)} AS BIGINT) AS idx
            FROM {qn(ranged)} m JOIN (VALUES {", ".join(offsets)}) AS o(pid, off) ON m.pid = o.pid
            WHERE m.k IS NOT NULL"""), indexed)
        groups = spark.sql(f"""
            SELECT idx, CAST(MIN(k) AS STRING) AS lo, CAST(MAX(k) AS STRING) AS hi,
                   COUNT(*) AS n, SUM(b) AS bytes, MAX(b) AS mx
            FROM {qn(indexed)} GROUP BY idx ORDER BY MIN(k)""").collect()
        for i, g in enumerate(groups):
            lo = key_literal(g["lo"], key_type)
            if i + 1 < len(groups):  # half-open: the next range starts where this one ends
                predicate = f"{k} >= {lo} AND {k} < {key_literal(groups[i + 1]['lo'], key_type)}"
            elif is_timestamp(key_type):  # closed just above the largest key seen (see next_millisecond)
                predicate = f"{k} >= {lo} AND {k} < {key_literal(next_millisecond(g['hi']), key_type)}"
            else:  # closed at the largest key seen, so later inserts are not swept in
                predicate = f"{k} >= {lo} AND {k} <= {key_literal(g['hi'], key_type)}"
            batches.append(Batch(i, predicate, int(g["n"]), _int(g["bytes"]), g["lo"], g["hi"], _int(g["mx"])))
        numbering = spark.createDataFrame([(int(g["idx"]), i) for i, g in enumerate(groups)], "idx BIGINT, seq INT")
        migrator._append(spark.table(qn(indexed)).join(F.broadcast(numbering), "idx").select("k", "b", "seq"), manifest)

    nulls = spark.sql(f"SELECT COUNT(*) AS n, SUM(b) AS bytes, MAX(b) AS mx FROM {qn(ranged)} WHERE k IS NULL").collect()[0]
    null_seq = len(batches)
    if nulls["n"]:  # a range predicate never matches NULL
        batches.append(Batch(null_seq, f"{k} IS NULL", int(nulls["n"]), _int(nulls["bytes"]), None, None, _int(nulls["mx"])))
    # Also creates the manifest when the source was empty.
    migrator._append(spark.sql(f"SELECT k, b, CAST({null_seq} AS INT) AS seq FROM {qn(ranged)} WHERE k IS NULL"), manifest)
    for table in (ranged, indexed):
        migrator._drop(table)
    # What each range must hold, as a digest of its keys and lengths. A range
    # is later checked against it on its own, so the table never has to be
    # joined to the manifest to know that every key arrived.
    digests = {int(r[0]): dotted(r[1:1 + WIDTH]) for r in spark.sql(
        f"SELECT seq, {key_sums_sql('k', 'b')} FROM {qn(manifest)} GROUP BY seq").collect()}
    batches = [dataclasses.replace(b, keys=digests.get(b.seq, ZERO)) for b in batches]
    return batches, {"rows": rows, "partitions": n_parts}


def _int(value: Any) -> Optional[int]:
    return None if value is None else int(value)
