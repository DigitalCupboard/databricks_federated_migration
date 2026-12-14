#!/usr/bin/env python3
"""Job entry point: one config file, one run id, seven things it can do.

    python jobs/run_migration.py --config conf/tables.json --run-id docs-2026-12 --mode migrate

  --mode selftest   prove this compute first: Delta, rename, idempotent writes,
                    large documents, cancellation, and for every table in the
                    config the federation hint and the key predicate. Reads no
                    payload from SQL Server. Run it before the first load.
                    In the bundle, selftest and signoff belong to the checks
                    job, which is never retried
  --mode plan       one narrow pass per table, no payload (same as --dry-run)
  --mode migrate    copy, verify, repair, publish (the default)
  --mode tail       add the rows above each target's largest key (append=True);
                    use a NEW run id for every tail load
  --mode validate   after a load or a tail load, with ITS run id: check every
                    stored document as an archive, as XML and, when the table
                    entry has "xsd", against its schema. Reads the Delta copy
                    only. Resumes: validated ranges are skipped
  --mode extract    after a load or a tail load, with ITS run id: write every
                    document as readable XML text into <target>_xml (or the
                    table entry's "xml_into"). Reads the Delta copy only. Resumes
  --mode signoff    after the last tail load: compare source and copy, spot-check
                    the other columns, print the sign-off report. One narrow pass

The run id is the handle of the load, not of the job run. Start the job again
with the same run id and it resumes: verified ranges are skipped, published
tables are left alone, and nothing that already arrived is read from SQL
Server again. Change the run id only to start a load from scratch.

Exit code
  0  migrate: every table is PUBLISHED (PLANNED for plan, VERIFIED when a table
     sets "publish": false); tail: the same, or EMPTY when nothing new was
     found; selftest: no check failed; signoff: every table READY; validate:
     every range of every table was validated. Documents with findings are
     printed and counted, and do NOT fail the run: the sign-off decides
     (set "require_valid": true on the table)
  1  anything else. A retry of migrate is cheap: it reads only what is missing.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from federated_migrator import FederatedTableMigrator  # noqa: E402

MODES = ("migrate", "plan", "selftest", "tail", "validate", "extract", "signoff")
NOT_FOR_MIGRATE = ("change_marker", "xsd", "xml_encoding", "require_valid", "xml_into")  # read by validate, extract, signoff


def selected(tables: list, wanted: str | None) -> list:
    """Tables whose source is `wanted`: the full name, or exactly its last part."""
    if not wanted:
        return tables
    name = wanted.lower()
    return [t for t in tables if t["source"].lower() == name or t["source"].lower().split(".")[-1].strip("`") == name]


def for_migrate(table: dict) -> dict:
    return {name: value for name, value in table.items() if name not in NOT_FOR_MIGRATE}


def selftest(migrator: FederatedTableMigrator, tables: list, run_id: str, doc_mb: int) -> int:
    results = []
    for i, table in enumerate(tables):  # the platform once, the source of every table
        # Recorded under a run id of its own, so that queries on the load's run id never see it.
        results.append(migrator.selftest(table["source"], table["key"], snapshot=table.get("snapshot"),
                                         platform=i == 0, doc_mb=doc_mb, run_id=f"selftest-{run_id}"))
    for result in results:
        print(result["text"])
    return 0 if all(result["ok"] for result in results) else 1


def signoff(migrator: FederatedTableMigrator, tables: list) -> int:
    reports = []
    for table in tables:
        options = {name: table.get(name) for name in ("target", "source_bytes", "payload", "source_hash", "snapshot",
                                                      "change_marker")}
        options["require_valid"] = bool(table.get("require_valid"))
        try:
            reports.append(migrator.signoff(table["source"], table["key"], **options))
        except Exception as exc:  # e.g. the target does not exist: that is a verdict, and the next table still gets one
            logging.getLogger("federated_migrator").error("sign-off of %s failed: %s", table["source"], exc)
            reports.append({"ready": False, "text": f"Sign-off for {table['source']}\n  verdict     NOT READY\n"
                                                    f"  because     the sign-off could not be made: {str(exc)[:500]}"})
    for report in reports:
        print(report["text"])
    return 0 if all(report["ready"] for report in reports) else 1


def validate(migrator: FederatedTableMigrator, tables: list, run_id: str, extract: bool = False) -> int:
    """mode=validate, and mode=extract: both are a pass over the documents of each table."""
    what = "Extraction" if extract else "Validation"
    reports = []
    for table in tables:
        try:
            target = migrator._target(table["source"], table.get("target"))
            if extract:
                reports.append(migrator.extract(target, run_id, into=table.get("xml_into"),
                                                xml_encoding=table.get("xml_encoding")))
            else:
                reports.append(migrator.validate(target, run_id, xsd=table.get("xsd"),
                                                 xml_encoding=table.get("xml_encoding")))
        except Exception as exc:  # the next table still gets its pass
            logging.getLogger("federated_migrator").error("%s of %s failed: %s", what.lower(), table["source"], exc)
            reports.append({"complete": False, "text": f"{what} for {table['source']}\n  result      could not "
                                                       f"be made: {str(exc)[:500]}"})
    for report in reports:
        print(report["text"])
    return 0 if all(report["complete"] for report in reports) else 1


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Federated SQL Server -> Delta migration, verified on Databricks")
    parser.add_argument("--config", required=True, help='JSON: {"migrator": {...}, "tables": [{...}]}')
    parser.add_argument("--run-id", required=True, help="stable name of this load; reuse it to resume")
    parser.add_argument("--mode", choices=MODES, default="migrate", help="what to do; see the top of this file")
    parser.add_argument("--table", help="only this source table: its full name, or exactly its last part")
    parser.add_argument("--target-schema", help="catalog.schema that receives the tables; overrides the config")
    parser.add_argument("--control-schema", help="catalog.schema of the log and manifests; overrides the config")
    parser.add_argument("--report-dir", help="folder that receives the final reports as files; overrides the config")
    parser.add_argument("--selftest-doc-mb", type=int, default=64,
                        help="size of the documents the self-test writes and reads back; set it to your largest document")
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
    if args.report_dir and args.report_dir.strip().lower() not in ("none", "-"):  # "none" is the bundle's way to say: no files
        settings["report_dir"] = args.report_dir

    if not settings.get("target_schema"):
        raise SystemExit("no target schema: pass --target-schema catalog.schema or set migrator.target_schema in the config")

    migrator = FederatedTableMigrator(**settings)
    if args.mode == "selftest":
        return selftest(migrator, tables, args.run_id, args.selftest_doc_mb)
    if args.mode == "signoff":
        return signoff(migrator, tables)
    if args.mode in ("validate", "extract"):
        return validate(migrator, tables, args.run_id, extract=args.mode == "extract")
    common = {"dry_run": args.dry_run or args.mode == "plan", "takeover": args.takeover}
    if args.mode == "tail":
        common["append"] = True
    results = migrator.migrate_all([for_migrate(t) for t in tables], run_id=args.run_id, **common)
    for result in results:
        print(result.summary())
    # A tail load that finds nothing above the target's largest key is a good answer, not a failure.
    return 0 if all(r.ok or (args.mode == "tail" and r.status == "EMPTY") for r in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
