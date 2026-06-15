"""Command-line entry point.

Usage:
    python -m cms_elt.cli run             # run incremental ELT (skips unchanged)
    python -m cms_elt.cli run --force     # ignore watermark, reprocess everything
    python -m cms_elt.cli status          # show freshness + last run per dataset

Set the source with:  CMS_SOURCE_MODE=live python -m cms_elt.cli run
"""
from __future__ import annotations

import argparse

import duckdb

from cms_elt.config import SOURCE_MODE, WAREHOUSE_PATH
from cms_elt.orchestrator import run_pipeline


def _cmd_run(args) -> None:
    runs = run_pipeline(force=args.force)
    print(f"\nSource mode: {SOURCE_MODE}")
    print(f"{'dataset':<22}{'status':<10}{'extracted':>10}{'loaded':>9}  message")
    print("-" * 88)
    for r in runs:
        print(f"{r.dataset_name:<22}{r.status:<10}{r.rows_extracted:>10}{r.rows_loaded:>9}  {r.message}")


def _cmd_status(args) -> None:
    con = duckdb.connect(str(WAREHOUSE_PATH))
    print("\n== Watermarks (data freshness) ==")
    try:
        rows = con.execute(
            """
            SELECT dataset_name, source_modified, last_loaded_at, row_count
            FROM _pipeline_watermark ORDER BY dataset_name;
            """
        ).fetchall()
        if not rows:
            print("  (no successful loads yet)")
        for name, modified, loaded_at, rc in rows:
            print(f"  {name:<22} source_modified={modified}  loaded_at={loaded_at}  rows={rc}")
    except duckdb.CatalogException:
        print("  (pipeline has not been initialized; run it first)")

    print("\n== Last 10 runs ==")
    try:
        runs = con.execute(
            """
            SELECT started_at, dataset_name, status, rows_loaded, message
            FROM _pipeline_runs ORDER BY started_at DESC LIMIT 10;
            """
        ).fetchall()
        for started, name, status, loaded, msg in runs:
            print(f"  {started}  {name:<22}{status:<9} rows={loaded}  {msg}")
    except duckdb.CatalogException:
        print("  (no runs recorded yet)")
    con.close()


def main() -> None:
    p = argparse.ArgumentParser(prog="cms_elt")
    sub = p.add_subparsers(dest="command", required=True)

    p_run = sub.add_parser("run", help="run the incremental ELT")
    p_run.add_argument("--force", action="store_true", help="ignore watermark")
    p_run.set_defaults(func=_cmd_run)

    p_status = sub.add_parser("status", help="show freshness and recent runs")
    p_status.set_defaults(func=_cmd_status)

    args = p.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
