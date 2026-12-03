#!/usr/bin/env python3
"""Job entry point: migrate every table in a config file under one run id.

    python jobs/run_migration.py --config conf/tables.prod.json --run-id docs-2026-12

The run id is the handle of the load, not of the job run. Start the job again
with the same run id and it resumes: verified ranges are skipped, published
tables are left alone, and nothing that already arrived is read from SQL
Server again. Change the run id only to start a load from scratch.

Exit code
  0  every table is PUBLISHED (PLANNED with --dry-run, VERIFIED when a table
     sets "publish": false)
  1  anything else. A retry is cheap: it reads only what is still missing.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from federated_migrator import FederatedTableMigrator  # noqa: E402


def selected(tables: list, wanted: str | None) -> list:
    """Tables whose source is `wanted`: the full name, or exactly its last part."""
    if not wanted:
        return tables
    name = wanted.lower()
    return [t for t in tables if t["source"].lower() == name or t["source"].lower().split(".")[-1].strip("`") == name]


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Federated SQL Server -> Delta migration, verified on Databricks")
    parser.add_argument("--config", required=True, help='JSON: {"migrator": {...}, "tables": [{...}]}')
    parser.add_argument("--run-id", required=True, help="stable name of this load; reuse it to resume")
    parser.add_argument("--table", help="only this source table: its full name, or exactly its last part")
    parser.add_argument("--target-schema", help="catalog.schema that receives the tables; overrides the config")
    parser.add_argument("--control-schema", help="catalog.schema of the log and manifests; overrides the config")
    parser.add_argument("--dry-run", action="store_true", help="plan only: one narrow pass, no payload is read")
    parser.add_argument("--takeover", action="store_true", help="continue a run another session still appears to hold")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(threadName)s %(message)s")
    with open(args.config, encoding="utf-8") as handle:
        config = json.load(handle)
    tables = selected(config["tables"], args.table)
    if not tables:
        raise SystemExit("no table in the config matches")
    settings = dict(config.get("migrator") or {})
    if args.target_schema:
        settings["target_schema"] = args.target_schema
    if args.control_schema:
        settings["control_schema"] = args.control_schema

    if not settings.get("target_schema"):
        raise SystemExit("no target schema: pass --target-schema catalog.schema or set migrator.target_schema in the config")

    migrator = FederatedTableMigrator(**settings)
    results = migrator.migrate_all(tables, run_id=args.run_id, dry_run=args.dry_run, takeover=args.takeover)
    for result in results:
        print(result.summary())
    return 0 if all(r.ok for r in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
