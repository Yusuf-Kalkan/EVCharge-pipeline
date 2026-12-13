"""Update EVCharge staging and commit the change-feed cursor atomically."""

import argparse
import hashlib
import json
from datetime import datetime
from pathlib import Path

from load_market import event_rows, read_capture
from load_stations import insert_batches, read_station_records, staging_rows, write_staging


def initialize(connection, manifest: dict, events: list[dict], snapshot: Path) -> int:
    national = json.loads((snapshot / "manifest.json").read_bytes())
    version = national["source_version"]
    cursor = manifest["next_event_cursor"]
    if (
        national.get("kind") != "national_snapshot"
        or manifest["baseline_version"] != version
        or manifest["source_version"] != version
        or manifest.get("start_event_cursor") is not None
        or events
        or type(cursor) is not int or cursor < 0
    ):
        raise ValueError("Initialization requires a zero-event capture anchored to this snapshot version.")

    saved = connection.execute("SELECT snapshot_version, event_cursor FROM incremental_state").fetchone()
    if saved is not None:
        if saved[0] != version:
            raise ValueError("The database was initialized from a different snapshot.")
        return saved[1]

    snapshot_ids = {station["id"] for station in read_station_records(snapshot)}
    staged_ids = {row[0] for row in connection.execute("SELECT station_id FROM stg_station").fetchall()}
    quarantined_ids = set()
    if connection.execute("""
        SELECT EXISTS (
            SELECT 1 FROM information_schema.tables
            WHERE table_schema = 'main' AND table_name = 'stg_station_quarantine'
        )
    """).fetchone()[0]:
        quarantined_ids = {
            row[0] for row in connection.execute("SELECT station_id FROM stg_station_quarantine").fetchall()
        }
    if not staged_ids.isdisjoint(quarantined_ids) or staged_ids | quarantined_ids != snapshot_ids:
        raise ValueError("The database station IDs do not match the national snapshot.")

    connection.execute("INSERT INTO incremental_state VALUES (TRUE, ?, ?, ?)", [version, version, cursor])
    return cursor


def apply_capture(connection, manifest: dict, events: list[dict], capture_id: str) -> tuple[int, int, int, int]:
    state = connection.execute("SELECT snapshot_version, source_version, event_cursor FROM incremental_state").fetchone()
    if state is None:
        raise ValueError("Initialize the incremental state from the national snapshot first.")
    snapshot_version, previous_version, cursor = state
    if connection.execute("SELECT 1 FROM applied_change_capture WHERE capture_id = ?", [capture_id]).fetchone():
        return 0, 0, 0, cursor
    start = manifest.get("start_event_cursor")
    end = manifest["next_event_cursor"]
    version = manifest["source_version"]
    if (
        manifest.get("snapshot_version") != snapshot_version
        or manifest.get("baseline_version") != snapshot_version
        or type(start) is not int or start != cursor
        or type(end) is not int or end < cursor
        or datetime.fromisoformat(version) < datetime.fromisoformat(previous_version)
    ):
        raise ValueError("Capture does not continue from this database's snapshot and committed cursor.")
    changes = event_rows(events, end)
    if (events and (events[0]["no"] <= cursor or events[-1]["no"] != end)) or (not events and end != cursor):
        raise ValueError("Capture events do not match the start or end cursor.")

    last_by_station = {event["id"]: event for event in events}
    records, removals = [], []
    required = {"id", "enlem", "boylam", "soket_sayisi", "soketler"}
    for station_id, event in last_by_station.items():
        if event["tur"] == "kaldirildi":
            removals.append((station_id, event["no"], datetime.fromisoformat(event["zaman"])))
            continue
        detail = event.get("kayit")
        if not isinstance(detail, dict) or detail.get("id") != station_id or not required <= detail.keys():
            raise ValueError(f"Event {event['no']} is missing the full current record for station {station_id}.")
        records.append(detail)

    stations, sockets = staging_rows(records)
    if last_by_station:
        removed_ids = [row[0] for row in removals]
        connection.execute(
            "DELETE FROM stg_station WHERE station_id IN (SELECT unnest(?::BIGINT[]))", [removed_ids],
        )
        quarantined, _, _ = write_staging(connection, stations, sockets, list(last_by_station), quarantine=True)
        connection.execute(
            "DELETE FROM station_inactive WHERE station_id IN (SELECT unnest(?::BIGINT[]))",
            [list(last_by_station)],
        )
        insert_batches(connection, "INSERT INTO station_inactive", removals)
        insert_batches(connection, """
            INSERT OR REPLACE INTO fact_station_change (
                event_id, station_id, event_at, event_type, operator_label, operator_attribution
            )
        """, changes)
    else:
        quarantined = 0

    connection.execute("UPDATE incremental_state SET source_version = ?, event_cursor = ?", [version, end])
    connection.execute("INSERT INTO applied_change_capture VALUES (?, ?)", [capture_id, end])
    return len(changes), len(removals), quarantined, end


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    parser.add_argument("--db", type=Path, required=True)
    parser.add_argument("--bootstrap-snapshot", type=Path, help="Initialize from a validated national snapshot.")
    args = parser.parse_args()
    try:
        import duckdb
    except ImportError:
        parser.exit(1, "Install the DuckDB Python package with python -m pip install duckdb.\n")

    try:
        path = args.capture / "manifest.json"
        before = path.read_bytes()
        manifest, _, events = read_capture(args.capture)
        if path.read_bytes() != before or not args.db.is_file():
            raise ValueError("Expected unchanged capture metadata and an existing staging database.")
        with duckdb.connect(str(args.db)) as connection:
            connection.execute("BEGIN TRANSACTION")
            connection.execute("""
                CREATE TABLE IF NOT EXISTS incremental_state (
                    singleton BOOLEAN PRIMARY KEY CHECK (singleton),
                    snapshot_version VARCHAR NOT NULL,
                    source_version VARCHAR NOT NULL,
                    event_cursor BIGINT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS applied_change_capture (
                    capture_id VARCHAR PRIMARY KEY,
                    end_cursor BIGINT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS station_inactive (
                    station_id BIGINT PRIMARY KEY,
                    removal_event_id BIGINT NOT NULL,
                    removed_at TIMESTAMP NOT NULL
                )
            """)
            if args.bootstrap_snapshot:
                cursor = initialize(connection, manifest, events, args.bootstrap_snapshot)
                message = f"Incremental state ready at event cursor {cursor}."
            else:
                capture_id = hashlib.sha256(before).hexdigest()
                count, removed, quarantined, cursor = apply_capture(connection, manifest, events, capture_id)
                message = f"Applied {count} events. Inactive: {removed}. Quarantined: {quarantined}. Cursor: {cursor}."
            connection.execute("COMMIT")
    except (AttributeError, KeyError, OSError, TypeError, ValueError, duckdb.Error) as exc:
        parser.exit(1, f"Incremental load failed: {exc}\n")
    print(message)


if __name__ == "__main__":
    main()
