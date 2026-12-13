"""Build EVCharge dimensions and materialize one observed daily station snapshot."""

import argparse
import json
from datetime import datetime
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS dim_date (
    date_key DATE PRIMARY KEY,
    year INTEGER NOT NULL,
    month INTEGER NOT NULL,
    day INTEGER NOT NULL,
    year_month VARCHAR NOT NULL
);
CREATE TABLE IF NOT EXISTS dim_location (
    location_key VARCHAR PRIMARY KEY,
    province VARCHAR,
    district VARCHAR
);
CREATE TABLE IF NOT EXISTS dim_operator (
    operator_key VARCHAR PRIMARY KEY,
    operator_code VARCHAR
);
CREATE TABLE IF NOT EXISTS fact_station_daily (
    snapshot_date DATE NOT NULL,
    source_version TIMESTAMP NOT NULL,
    station_id BIGINT NOT NULL,
    station_valid_from TIMESTAMP{revision_constraint},
    location_key VARCHAR NOT NULL,
    operator_key VARCHAR NOT NULL,
    is_public BOOLEAN NOT NULL,
    reported_socket_count INTEGER NOT NULL,
    ac_sockets BIGINT NOT NULL,
    dc_sockets BIGINT NOT NULL,
    unclassified_sockets BIGINT NOT NULL,
    has_dc_150 BOOLEAN NOT NULL,
    PRIMARY KEY (snapshot_date, station_id)
);
CREATE TABLE IF NOT EXISTS modeled_station_snapshot (
    source_version TIMESTAMP PRIMARY KEY,
    station_count BIGINT NOT NULL
);
CREATE OR REPLACE VIEW mart_daily_network AS
SELECT
    f.snapshot_date,
    COALESCE(l.province, 'Bilinmiyor') AS province,
    f.is_public,
    COUNT(*) AS station_count,
    SUM(f.ac_sockets) AS ac_socket_count,
    SUM(f.dc_sockets) AS dc_socket_count,
    SUM(f.unclassified_sockets) AS unclassified_socket_count,
    COUNT(*) FILTER (WHERE f.has_dc_150) AS dc_150_station_count
FROM fact_station_daily AS f
JOIN dim_location AS l USING (location_key)
GROUP BY 1, 2, 3
"""

STATION_DIMENSION = """
CREATE TABLE IF NOT EXISTS dim_station (
    station_id BIGINT NOT NULL,
    valid_from TIMESTAMP NOT NULL,
    valid_to TIMESTAMP,
    signature VARCHAR NOT NULL,
    station_name VARCHAR,
    location_key VARCHAR NOT NULL,
    operator_key VARCHAR NOT NULL,
    access_class VARCHAR,
    latitude DOUBLE,
    longitude DOUBLE,
    PRIMARY KEY (station_id, valid_from)
);
"""

OBSERVED_STATIONS = """
CREATE OR REPLACE TEMP TABLE observed_stations AS
SELECT
    station_id, station_name, province, district, operator_code, access_class,
    latitude, longitude,
    md5(to_json(struct_pack(province := province, district := district))) AS location_key,
    md5(to_json(struct_pack(code := operator_code))) AS operator_key,
    md5(to_json(struct_pack(
        name := station_name, province := province, district := district,
        code := operator_code, access := access_class, lat := latitude, lon := longitude
    ))) AS signature
FROM (
    SELECT
        station_id, station_name, NULLIF(TRIM(province), '') AS province,
        NULLIF(TRIM(district), '') AS district, NULLIF(TRIM(operator_code), '') AS operator_code,
        access_class, latitude, longitude
    FROM stg_station
) AS normalized
"""

DAILY_FACT = """
INSERT INTO fact_station_daily
WITH socket_counts AS (
    SELECT
        station_id,
        SUM(socket_quantity) FILTER (WHERE current_type = 'AC') AS ac_sockets,
        SUM(socket_quantity) FILTER (WHERE current_type = 'DC') AS dc_sockets,
        SUM(socket_quantity) FILTER (
            WHERE current_type IS NULL OR current_type NOT IN ('AC', 'DC')
        ) AS unclassified_sockets,
        BOOL_OR(current_type = 'DC' AND power_kw >= 150 AND socket_quantity > 0) AS has_dc_150
    FROM stg_socket
    GROUP BY station_id
)
SELECT
    ?, ?, s.station_id, {station_revision}, d.location_key, d.operator_key,
    COALESCE(d.access_class = 'herkese_acik', FALSE), s.socket_count,
    COALESCE(c.ac_sockets, 0), COALESCE(c.dc_sockets, 0), COALESCE(c.unclassified_sockets, 0),
    COALESCE(c.has_dc_150, FALSE)
FROM stg_station s
{station_join}
LEFT JOIN socket_counts c ON s.station_id = c.station_id
"""


def update_station_dimension(connection, version: datetime) -> None:
    connection.execute(STATION_DIMENSION)
    connection.execute("""
        UPDATE dim_station AS d SET valid_to = ?
        WHERE d.valid_to IS NULL AND NOT EXISTS (
            SELECT 1 FROM observed_stations AS o
            WHERE o.station_id = d.station_id AND o.signature = d.signature
        )
    """, [version])
    connection.execute("""
        INSERT INTO dim_station
        SELECT
            o.station_id, ?, NULL, o.signature, o.station_name, o.location_key,
            o.operator_key, o.access_class, o.latitude, o.longitude
        FROM observed_stations AS o
        WHERE NOT EXISTS (
            SELECT 1 FROM dim_station AS d WHERE d.station_id = o.station_id AND d.valid_to IS NULL
        )
    """, [version])


def model_snapshot(connection, *, core_only: bool = False, snapshot: Path | None = None) -> tuple[datetime, int, bool]:
    if snapshot is None:
        state = connection.execute("SELECT source_version FROM incremental_state").fetchone()
        if state is None:
            raise ValueError("Initialize the station source version before modeling.")
        source_version = state[0]
    else:
        manifest = json.loads((snapshot / "manifest.json").read_bytes())
        if manifest.get("kind") != "national_snapshot" or manifest.get("complete") is not True:
            raise ValueError("Expected a completed national snapshot for the core model.")
        source_version = manifest["source_version"]
    version = datetime.fromisoformat(source_version)
    day = version.date()
    connection.execute(SCHEMA.format(revision_constraint="" if core_only else " NOT NULL"))
    revision_required = connection.execute("""
        SELECT is_nullable = 'NO' FROM information_schema.columns
        WHERE table_schema = 'main' AND table_name = 'fact_station_daily' AND column_name = 'station_valid_from'
    """).fetchone()[0]
    if revision_required == core_only:
        raise ValueError("Use a separate database for a different model stage. Replay the captures to build station history.")

    previous = connection.execute("""
        SELECT station_count FROM modeled_station_snapshot WHERE source_version = ?
    """, [version]).fetchone()
    if previous is not None:
        return version, previous[0], False
    latest = connection.execute("SELECT MAX(source_version) FROM modeled_station_snapshot").fetchone()[0]
    if latest is not None and version < latest:
        raise ValueError("Source version is older than the modeled station history.")

    connection.execute(OBSERVED_STATIONS)
    connection.execute("""
        INSERT OR IGNORE INTO dim_date
        SELECT d, YEAR(d), MONTH(d), DAY(d), STRFTIME(d, '%Y-%m')
        FROM (SELECT ?::DATE AS d)
    """, [day])
    connection.execute("""
        INSERT OR IGNORE INTO dim_location
        SELECT DISTINCT location_key, province, district FROM observed_stations
    """)
    connection.execute("""
        INSERT OR IGNORE INTO dim_operator
        SELECT DISTINCT operator_key, operator_code FROM observed_stations
    """)
    if not core_only:
        update_station_dimension(connection, version)
    connection.execute("DELETE FROM fact_station_daily WHERE snapshot_date = ?", [day])
    connection.execute(DAILY_FACT.format(
        station_revision="NULL" if core_only else "d.valid_from",
        station_join=(
            "JOIN observed_stations d ON s.station_id = d.station_id" if core_only
            else "JOIN dim_station d ON s.station_id = d.station_id AND d.valid_to IS NULL"
        ),
    ), [day, version])
    count = connection.execute("SELECT COUNT(*) FROM fact_station_daily WHERE snapshot_date = ?", [day]).fetchone()[0]
    connection.execute("INSERT INTO modeled_station_snapshot VALUES (?, ?)", [version, count])
    return version, count, True


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True)
    parser.add_argument("--core-only", action="store_true", help="Model the network without dim_station.")
    parser.add_argument("--snapshot", type=Path, help="Use a loaded national snapshot before initializing the market cursor.")
    args = parser.parse_args()
    if args.snapshot and not args.core_only:
        parser.error("--snapshot requires --core-only.")
    if not args.db.is_file():
        parser.error("--db must refer to an existing EVCharge database.")
    try:
        import duckdb
    except ImportError:
        parser.exit(1, "Install the DuckDB Python package with python -m pip install duckdb.\n")
    try:
        with duckdb.connect(str(args.db)) as connection:
            connection.execute("BEGIN TRANSACTION")
            version, count, created = model_snapshot(connection, core_only=args.core_only, snapshot=args.snapshot)
            connection.execute("COMMIT")
    except (KeyError, ValueError, OSError, duckdb.Error) as exc:
        parser.exit(1, f"Station modeling failed: {exc}\n")
    status = "modeled" if created else "already modeled"
    print(f"Source {version.isoformat()} {status}: {count} stations.")


if __name__ == "__main__":
    main()
