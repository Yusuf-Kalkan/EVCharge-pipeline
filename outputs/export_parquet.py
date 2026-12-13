"""Export the EVCharge baseline or modeled warehouse as Parquet."""

import argparse
import json
import tempfile
from contextlib import contextmanager
from datetime import date, datetime
from pathlib import Path

from validate_raw import validate_run


@contextmanager
def export_target(output_dir: Path):
    output_dir = output_dir.resolve()
    if output_dir.exists():
        raise FileExistsError(f"Export directory already exists: {output_dir}")
    output_dir.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output_dir.parent) as temporary:
        target = Path(temporary) / "export"
        target.mkdir()
        yield target
        target.rename(output_dir)


def export_facts(db: Path, snapshot: Path, output_dir: Path) -> tuple[int, int]:
    import duckdb

    _, source_count = validate_run(snapshot)
    manifest = json.loads((snapshot / "manifest.json").read_bytes())
    if manifest.get("kind") != "national_snapshot" or manifest.get("source_total") != source_count:
        raise ValueError("Expected a completed national snapshot.")
    snapshot_date = datetime.fromisoformat(manifest["source_version"]).date()

    with export_target(output_dir) as target:
        with duckdb.connect(str(db), read_only=True) as c:
            has_incremental_state = c.execute("""
                SELECT EXISTS (
                    SELECT 1 FROM information_schema.tables
                    WHERE table_schema = 'main' AND table_name = 'incremental_state'
                )
            """).fetchone()[0]
            if has_incremental_state:
                version = c.execute("SELECT source_version FROM incremental_state").fetchone()
                if version != (manifest["source_version"],):
                    raise ValueError("Database source version does not match the requested snapshot.")
            stations = c.execute("SELECT COUNT(*) FROM stg_station").fetchone()[0]
            quarantined = c.execute("""
                SELECT COUNT(*) FROM information_schema.tables
                WHERE table_schema = 'main' AND table_name = 'stg_station_quarantine'
            """).fetchone()[0]
            if quarantined:
                quarantined = c.execute("SELECT COUNT(*) FROM stg_station_quarantine").fetchone()[0]
            if stations + quarantined != source_count:
                raise ValueError("Station staging and quarantine counts do not match the snapshot.")

            changes = c.execute("SELECT COUNT(*) FROM fact_station_change").fetchone()[0]
            c.execute("""
                COPY (
                    SELECT s.*, dated.snapshot_date,
                           STRFTIME(dated.snapshot_date, '%Y-%m') AS year_month
                    FROM stg_station AS s
                    CROSS JOIN (SELECT ?::DATE AS snapshot_date) AS dated
                ) TO ? (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (year_month))
            """, [snapshot_date, str(target / "fact_station_daily")])
            c.execute("""
                COPY (
                    SELECT *, STRFTIME(event_at, '%Y-%m') AS year_month
                    FROM fact_station_change
                ) TO ? (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (year_month))
            """, [str(target / "fact_station_change")])
    return stations, changes


def export_warehouse(db: Path, output_dir: Path, since: date | None) -> dict[str, int]:
    import duckdb

    counts = {}
    partitioned = [("fact_station_daily", "snapshot_date")]
    flat = ["dim_date", "dim_location", "dim_operator"]
    with export_target(output_dir) as target:
        with duckdb.connect(str(db), read_only=True) as connection:
            connection.execute("BEGIN TRANSACTION")
            tables = {name for (name,) in connection.execute("""
                SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'
            """).fetchall()}
            modeled = connection.execute("SELECT MAX(source_version) FROM modeled_station_snapshot").fetchone()[0]
            if modeled is None:
                raise ValueError("Model the current source version before exporting the warehouse.")
            source_version = modeled.isoformat()
            if "incremental_state" in tables:
                state = connection.execute("SELECT source_version FROM incremental_state").fetchone()
                if state is None or modeled != datetime.fromisoformat(state[0]):
                    raise ValueError("Model the current source version before exporting the warehouse.")
                source_version = state[0]

            if "fact_station_change" in tables or "dim_station" in tables:
                partitioned.append(("fact_station_change", "event_at"))
            if "fact_tariff" in tables or "dim_station" in tables:
                flat.append("fact_tariff")
            flat.extend(table for table in ("dim_station", "fact_epdk_monthly_energy") if table in tables)

            for table, column in partitioned:
                counts[table] = connection.execute(f"""
                    COPY (
                        SELECT *, STRFTIME({column}, '%Y-%m') AS year_month
                        FROM {table}
                        WHERE {column} >= ?
                    ) TO ? (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (year_month))
                """, [since or date.min, str(target / table)]).fetchone()[0]

            for table in flat:
                counts[table] = connection.execute(
                    f"COPY {table} TO ? (FORMAT PARQUET, COMPRESSION ZSTD)",
                    [str(target / f"{table}.parquet")],
                ).fetchone()[0]
            connection.execute("COMMIT")
        (target / "manifest.json").write_text(json.dumps({
            "source_version": source_version,
            "facts_since": since.isoformat() if since else None,
            "row_counts": counts,
        }, indent=2) + "\n", encoding="utf-8")
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--snapshot", type=Path, help="Export the original verified baseline.")
    mode.add_argument("--warehouse", action="store_true", help="Export modeled dimensions and facts.")
    parser.add_argument("--since", type=date.fromisoformat, help="Inclusive warehouse fact cutoff (YYYY-MM-DD).")
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    if args.since is not None and not args.warehouse:
        parser.error("--since is available with --warehouse.")
    try:
        import duckdb
    except ImportError:
        parser.exit(1, "Install the DuckDB Python package with python -m pip install duckdb.\n")
    try:
        if args.warehouse:
            counts = export_warehouse(args.db, args.output_dir, args.since)
            stations, changes = counts["fact_station_daily"], counts.get("fact_station_change", 0)
        else:
            stations, changes = export_facts(args.db, args.snapshot, args.output_dir)
    except (AttributeError, KeyError, OSError, TypeError, ValueError, duckdb.Error) as exc:
        parser.exit(1, f"Parquet export failed: {exc}\n")
    print(f"Exported {stations} station snapshot rows and {changes} change events to {args.output_dir}.")


if __name__ == "__main__":
    main()
