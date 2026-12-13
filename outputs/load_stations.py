"""Load a validated EVCharge run into the DuckDB station staging table."""

import argparse
import hashlib
import json
from pathlib import Path

from validate_raw import validate_run

INVALID_COORDINATES = """
latitude IS NULL OR longitude IS NULL
OR latitude NOT BETWEEN 35.5 AND 42.5
OR longitude NOT BETWEEN 25.5 AND 45.0
"""

CREATE_STAGING = """
CREATE TABLE IF NOT EXISTS stg_station (
    station_id BIGINT PRIMARY KEY,
    station_name VARCHAR,
    province VARCHAR,
    district VARCHAR,
    operator_code VARCHAR,
    access_class VARCHAR,
    latitude DOUBLE,
    longitude DOUBLE,
    socket_count INTEGER,
    max_power_kw DOUBLE
)
"""

CREATE_SOCKET_STAGING = """
CREATE TABLE IF NOT EXISTS stg_socket (
    station_id BIGINT,
    socket_position INTEGER,
    socket_number VARCHAR,
    socket_type VARCHAR,
    current_type VARCHAR,
    power_kw DOUBLE,
    socket_quantity INTEGER,
    PRIMARY KEY (station_id, socket_position)
)
"""

UPSERT_STATIONS = """
INSERT OR REPLACE INTO stg_station (
    station_id, station_name, province, district, operator_code, access_class,
    latitude, longitude, socket_count, max_power_kw
)
"""

INSERT_SOCKETS = """
INSERT INTO stg_socket (
    station_id, socket_position, socket_number, socket_type,
    current_type, power_kw, socket_quantity
)
"""


def read_station_records(run_dir: Path):
    manifest_path = run_dir / "manifest.json"
    manifest_bytes = manifest_path.read_bytes()
    validate_run(run_dir)
    if manifest_path.read_bytes() != manifest_bytes:
        raise ValueError("Manifest changed during validation.")

    for page in json.loads(manifest_bytes)["pages"]:
        body = (run_dir / page["file"]).read_bytes()
        if hashlib.sha256(body).hexdigest() != page["sha256"]:
            raise ValueError(f"Page {page['page']} changed during validation.")

        yield from json.loads(body)["veri"]["istasyonlar"]


def staging_rows(records) -> tuple[list[tuple], list[tuple]]:
    station_rows = []
    socket_rows = []
    for station in records:
        province = station.get("il") or {}
        district = station.get("ilce") or {}
        operator = station.get("operator") or {}
        station_id = station["id"]
        station_rows.append((
            station_id,
            station.get("ad"),
            province.get("ad"),
            district.get("ad"),
            operator.get("kod"),
            station.get("kullanim"),
            station.get("enlem"),
            station.get("boylam"),
            station.get("soket_sayisi"),
            station.get("en_yuksek_kw"),
        ))
        sockets = station.get("soketler")
        if sockets is None:
            continue
        if not isinstance(sockets, list) or any(not isinstance(socket, dict) for socket in sockets):
            raise ValueError(f"Station {station_id}: expected soketler to be a list of objects.")
        for position, socket in enumerate(sockets, start=1):
            socket_rows.append((
                station_id,
                position,
                socket.get("soket_no"),
                socket.get("tip"),
                socket.get("akim"),
                socket.get("kw"),
                socket.get("adet"),
            ))
    return station_rows, socket_rows


def check_staging(connection) -> tuple[int, int]:
    invalid_stations, missing_operator = connection.execute(f"""
        SELECT
            COUNT(*) FILTER (
                WHERE ({INVALID_COORDINATES}) OR socket_count IS NULL OR socket_count < 0
            ),
            COUNT(*) FILTER (WHERE operator_code IS NULL OR TRIM(operator_code) = '')
        FROM stg_station JOIN incoming_station_ids USING (station_id)
    """).fetchone()
    invalid_sockets = connection.execute("""
        SELECT COUNT(*)
        FROM stg_socket JOIN incoming_station_ids USING (station_id)
        WHERE socket_quantity IS NULL OR socket_quantity < 0
    """).fetchone()[0]
    if invalid_stations or invalid_sockets:
        raise ValueError(
            f"G2 rejected {invalid_stations} station rows and {invalid_sockets} socket rows. "
            "Check coordinate bounds and socket counts."
        )

    mismatched_counts = connection.execute("""
        WITH socket_totals AS (
            SELECT station_id, SUM(socket_quantity) AS socket_total
            FROM stg_socket JOIN incoming_station_ids USING (station_id)
            GROUP BY station_id
        )
        SELECT COUNT(*)
        FROM stg_station
        JOIN incoming_station_ids USING (station_id)
        LEFT JOIN socket_totals USING (station_id)
        WHERE socket_count <> COALESCE(socket_total, 0)
    """).fetchone()[0]
    return missing_operator, mismatched_counts


def quarantine_coordinates(connection) -> int:
    connection.execute("""
        CREATE TABLE IF NOT EXISTS stg_station_quarantine (
            station_id BIGINT PRIMARY KEY,
            latitude DOUBLE,
            longitude DOUBLE,
            reason VARCHAR NOT NULL
        )
    """)
    connection.execute(f"""
        CREATE TEMP TABLE rejected_coordinates AS
        SELECT station_id, latitude, longitude, 'coordinate_outside_turkey_bounds' AS reason
        FROM stg_station JOIN incoming_station_ids USING (station_id)
        WHERE {INVALID_COORDINATES}
    """)
    connection.execute("""
        DELETE FROM stg_station_quarantine USING incoming_station_ids
        WHERE stg_station_quarantine.station_id = incoming_station_ids.station_id
    """)
    connection.execute("INSERT INTO stg_station_quarantine SELECT * FROM rejected_coordinates")
    connection.execute("""
        DELETE FROM stg_socket USING rejected_coordinates
        WHERE stg_socket.station_id = rejected_coordinates.station_id
    """)
    connection.execute("""
        DELETE FROM stg_station USING rejected_coordinates
        WHERE stg_station.station_id = rejected_coordinates.station_id
    """)
    return connection.execute("SELECT COUNT(*) FROM rejected_coordinates").fetchone()[0]


def insert_batches(connection, statement: str, rows: list[tuple]) -> None:
    if not rows:
        return
    values = "(" + ", ".join("?" for _ in rows[0]) + ")"
    batch_size = 500
    for start in range(0, len(rows), batch_size):
        batch = rows[start:start + batch_size]
        placeholders = ", ".join([values] * len(batch))
        parameters = [value for row in batch for value in row]
        connection.execute(f"{statement} VALUES {placeholders}", parameters)


def write_staging(connection, stations, sockets, affected_ids, quarantine: bool) -> tuple[int, int, int]:
    connection.execute(CREATE_STAGING)
    connection.execute(CREATE_SOCKET_STAGING)
    connection.execute("""
        CREATE TEMP TABLE incoming_station_ids AS
        SELECT unnest(?::BIGINT[]) AS station_id
    """, [affected_ids])
    insert_batches(connection, UPSERT_STATIONS, stations)
    connection.execute("""
        DELETE FROM stg_socket USING incoming_station_ids
        WHERE stg_socket.station_id = incoming_station_ids.station_id
    """)
    insert_batches(connection, INSERT_SOCKETS, sockets)
    quarantined = quarantine_coordinates(connection) if quarantine else 0
    missing_operator, mismatched = check_staging(connection)
    return quarantined, missing_operator, mismatched


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_dir", type=Path, help="Directory containing manifest.json and raw/.")
    parser.add_argument("--db", type=Path, required=True, help="Path to the DuckDB database file.")
    parser.add_argument(
        "--quarantine-invalid-coordinates", action="store_true",
        help="Keep out-of-bounds stations in a separate quarantine table and commit the remaining rows.",
    )
    args = parser.parse_args()

    try:
        import duckdb
    except ImportError:
        parser.exit(1, "Install the DuckDB Python package with python -m pip install duckdb.\n")

    try:
        stations, sockets = staging_rows(read_station_records(args.run_dir))
        args.db.parent.mkdir(parents=True, exist_ok=True)
        with duckdb.connect(str(args.db)) as connection:
            connection.execute("BEGIN TRANSACTION")
            if connection.execute("""
                SELECT EXISTS (
                    SELECT 1 FROM information_schema.tables
                    WHERE table_schema = 'main' AND table_name = 'incremental_state'
                )
            """).fetchone()[0]:
                raise ValueError("This database tracks incremental changes. Load a new snapshot into a new database.")
            quarantined, missing_operator, mismatched = write_staging(
                connection, stations, sockets, [station[0] for station in stations],
                args.quarantine_invalid_coordinates,
            )
            station_total = connection.execute("SELECT COUNT(*) FROM stg_station").fetchone()[0]
            socket_total = connection.execute("SELECT COUNT(*) FROM stg_socket").fetchone()[0]
            connection.execute("COMMIT")
    except (AttributeError, ValueError, OSError, duckdb.Error) as exc:
        parser.exit(1, f"Load failed: {exc}\n")

    if missing_operator or mismatched:
        print(f"G2 warnings: {missing_operator} missing operator codes, {mismatched} socket count discrepancies.")
    if quarantined:
        print(f"G2 quarantined {quarantined} stations with invalid coordinates.")
    print(f"Processed {len(stations)} stations and {len(sockets)} socket rows.")
    print(f"stg_station contains {station_total} rows; stg_socket contains {socket_total} rows in {args.db}.")


if __name__ == "__main__":
    main()
