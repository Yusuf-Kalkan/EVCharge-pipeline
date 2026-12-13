"""Export the current public DC station inventory for corridor analysis."""

import argparse
import hashlib
import json
from datetime import datetime
from pathlib import Path

import duckdb

from export_parquet import export_target


def export_corridor_stations(db: Path, output: Path, min_dc_kw: float, bbox: list[float] | None) -> tuple[int, str]:
    bounds = bbox or [-180, -90, 180, 90]
    west, south, east, north = bounds
    if not (-180 <= west < east <= 180 and -90 <= south < north <= 90):
        raise ValueError("Expected bounds as WEST SOUTH EAST NORTH in decimal degrees.")
    if not 0 < min_dc_kw < float("inf"):
        raise ValueError("Minimum DC power must be a positive, finite number.")
    if not db.is_file():
        raise ValueError(f"Database does not exist: {db}")

    with export_target(output) as target:
        parquet = target / "station_snapshot.parquet"
        with duckdb.connect(str(db), read_only=True) as connection:
            connection.execute("BEGIN TRANSACTION")
            state = connection.execute("SELECT source_version, event_cursor FROM incremental_state").fetchone()
            if state is None:
                raise ValueError("Initialize the source state before exporting stations.")
            version, cursor = state
            stamp = datetime.fromisoformat(version)
            if connection.execute("SELECT MAX(source_version) FROM modeled_station_snapshot").fetchone()[0] != stamp:
                raise ValueError("Model the current station source version before exporting it.")

            rows = connection.execute("""
                COPY (
                    WITH dc_power AS (
                        SELECT station_id, MAX(power_kw) AS max_dc_kw
                        FROM stg_socket
                        WHERE current_type = 'DC' AND socket_quantity > 0
                        GROUP BY station_id
                    )
                    SELECT ?::DATE AS snapshot_date, ?::TIMESTAMP AS source_version,
                           s.station_id, s.station_name, s.district, s.longitude, s.latitude,
                           s.access_class, d.max_dc_kw, s.province
                    FROM stg_station AS s
                    JOIN dc_power AS d USING (station_id)
                    WHERE s.access_class = 'herkese_acik' AND d.max_dc_kw >= ?
                      AND s.longitude BETWEEN ? AND ? AND s.latitude BETWEEN ? AND ?
                    ORDER BY s.station_id
                ) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)
            """, [stamp.date(), stamp, min_dc_kw, west, east, south, north, str(parquet)]).fetchone()[0]
            connection.execute("COMMIT")
        if rows == 0:
            raise ValueError("No eligible public DC stations match the power threshold and bounds.")
        manifest = {
            "source": "VeriApi.Pro",
            "source_version": version,
            "snapshot_date": stamp.date().isoformat(),
            "event_cursor": cursor,
            "access_class": "herkese_acik",
            "min_dc_kw": min_dc_kw,
            "bbox_west_south_east_north": bbox,
            "rows": rows,
            "file": parquet.name,
            "sha256": hashlib.sha256(parquet.read_bytes()).hexdigest(),
        }
        (target / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return rows, version


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--min-dc-kw", type=float, default=50)
    parser.add_argument("--bbox", type=float, nargs=4, metavar=("WEST", "SOUTH", "EAST", "NORTH"))
    args = parser.parse_args()
    try:
        rows, version = export_corridor_stations(args.db, args.output_dir, args.min_dc_kw, args.bbox)
    except (OSError, ValueError, duckdb.Error) as error:
        parser.exit(1, f"Corridor export failed: {error}\n")
    print(f"Exported {rows} public DC stations from source {version} to {args.output_dir}.")


if __name__ == "__main__":
    main()
