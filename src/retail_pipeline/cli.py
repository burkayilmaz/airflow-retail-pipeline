"""Command-line entry point for running the retail pipeline locally."""

from __future__ import annotations

import argparse
import json
import logging
import os
from collections.abc import Sequence
from pathlib import Path

from retail_pipeline.cloud_export import export_raw_parquet, upload_export_to_s3
from retail_pipeline.config import get_settings
from retail_pipeline.extract import extract_snapshot
from retail_pipeline.load import load_snapshot
from retail_pipeline.pipeline import run_dbt


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="retail-pipeline",
        description="Extract DummyJSON retail data, load DuckDB and build dbt models.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    run_parser = subparsers.add_parser("run", help="Run extract -> load -> dbt build")
    run_parser.add_argument("--date", help="Ingestion date (YYYY-MM-DD); defaults to today UTC")
    run_parser.add_argument("--skip-dbt", action="store_true", help="Skip dbt after loading")

    extract_parser = subparsers.add_parser("extract", help="Only write the raw JSON snapshot")
    extract_parser.add_argument("--date", help="Ingestion date (YYYY-MM-DD); defaults to today UTC")

    load_parser = subparsers.add_parser("load", help="Only load a raw snapshot into DuckDB")
    load_parser.add_argument("--date", help="Ingestion date (YYYY-MM-DD); defaults to today UTC")

    dbt_parser = subparsers.add_parser("dbt", help="Run a dbt command (default: build)")
    dbt_parser.add_argument("dbt_command", nargs="?", default="build")
    dbt_parser.add_argument("extra", nargs=argparse.REMAINDER)

    export_parser = subparsers.add_parser(
        "export-raw",
        help="Export raw snapshot tables to Parquet and optionally upload them to S3",
    )
    export_parser.add_argument(
        "--output-dir",
        help="Directory for Parquet export (default: <data_dir>/export)",
    )
    export_parser.add_argument(
        "--s3-uri",
        help="Upload exported files to s3://bucket/prefix (or set RETAIL_S3_URI)",
    )

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    settings = get_settings()

    if args.command == "run":
        extract_result = extract_snapshot(args.date, settings=settings)
        load_result = load_snapshot(extract_result.ingestion_date, settings=settings)
        summary = {
            "ingestion_date": extract_result.ingestion_date,
            "raw_dir": str(extract_result.raw_dir),
            "warehouse_path": str(load_result.warehouse_path),
            "raw_row_counts": load_result.row_counts,
        }
        if not args.skip_dbt:
            run_dbt("build", settings=settings)
            summary["dbt_status"] = "success"
        print(json.dumps(summary, indent=2))
        return 0

    if args.command == "extract":
        result = extract_snapshot(args.date, settings=settings)
        print(
            json.dumps(
                {"ingestion_date": result.ingestion_date, "record_counts": result.record_counts}
            )
        )
        return 0

    if args.command == "load":
        result = load_snapshot(args.date, settings=settings)
        print(
            json.dumps(
                {
                    "ingestion_date": result.ingestion_date,
                    "warehouse_path": str(result.warehouse_path),
                    "row_counts": result.row_counts,
                }
            )
        )
        return 0

    if args.command == "dbt":
        run_dbt(args.dbt_command, settings=settings, extra_args=args.extra)
        return 0

    if args.command == "export-raw":
        output_dir = Path(args.output_dir).expanduser().resolve() if args.output_dir else None
        export = export_raw_parquet(settings=settings, output_dir=output_dir)
        s3_uri = args.s3_uri or os.getenv("RETAIL_S3_URI")
        uploaded: list[str] = []
        if s3_uri:
            uploaded = upload_export_to_s3(export, s3_uri)
        print(
            json.dumps(
                {
                    "output_dir": str(export.output_dir),
                    "files": {table: str(path) for table, path in export.files.items()},
                    "row_counts": export.row_counts,
                    "uploaded": uploaded,
                },
                indent=2,
            )
        )
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
