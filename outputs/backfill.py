"""Rebuild EVCharge station history in a new DuckDB file from saved captures."""

import argparse
import hashlib
import json
import os
import subprocess
import tempfile
from datetime import date, datetime
from pathlib import Path

import duckdb

from load_market import read_capture
from run_daily import run_step


def archived_captures(root: Path, baseline: str, cursor: int) -> list[Path]:
    if not root.is_dir():
        raise ValueError(f"Daily archive directory does not exist: {root}")

    captures = []
    seen = set()
    for path in sorted(root.glob("*/manifest.json")):
        content = path.read_bytes()
        capture_id = hashlib.sha256(content).hexdigest()
        if capture_id in seen:
            continue
        seen.add(capture_id)
        manifest = json.loads(content)
        start = manifest.get("start_event_cursor")
        end = manifest.get("next_event_cursor")
        if manifest.get("baseline_version") != baseline or type(start) is not int or type(end) is not int:
            raise ValueError(f"Capture does not belong to the daily archive chain: {path.parent.name}")
        captures.append((datetime.fromisoformat(manifest["source_version"]), start, end, path.parent))

    ordered = []
    for _, start, end, directory in sorted(captures):
        if start != cursor or end < start:
            raise ValueError(f"Archive chain breaks at {directory.name}: expected cursor {cursor}, found {start}.")
        ordered.append(directory)
        cursor = end
    return ordered


def backfill(since: date, snapshot: Path, seed: Path, archives: Path, db: Path, history: Path | None) -> None:
    if db.exists():
        raise ValueError(f"Choose a new DuckDB output path: {db}")
    baseline = json.loads((snapshot / "manifest.json").read_bytes())["source_version"]
    seed_manifest, _, _ = read_capture(seed)
    seed_cursor = seed_manifest["next_event_cursor"]
    ordered = archived_captures(archives, baseline, seed_cursor)
    if history is not None:
        history_manifest, _, _ = read_capture(history)
        if (
            history_manifest["next_event_cursor"] > seed_cursor
            or datetime.fromisoformat(history_manifest["source_version"]) > datetime.fromisoformat(baseline)
        ):
            raise ValueError("The optional event history must end at or before the national snapshot.")
    db.parent.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(prefix=".evcharge-backfill-", dir=db.parent) as temporary:
        rebuilt = Path(temporary) / "rebuilt.duckdb"
        run_step("Load national snapshot", "load_stations.py", snapshot, "--db", rebuilt, "--quarantine-invalid-coordinates")
        if history is not None:
            run_step("Load archived events", "load_market.py", history, "--db", rebuilt)
        run_step("Load baseline tariffs", "load_market.py", seed, "--db", rebuilt)
        run_step("Initialize cursor", "apply_incremental.py", seed, "--db", rebuilt, "--bootstrap-snapshot", snapshot)
        run_step("Model baseline", "model_snapshot.py", "--db", rebuilt)
        for archive in ordered:
            run_step("Replay daily changes", "apply_incremental.py", archive, "--db", rebuilt)
            run_step("Replay daily tariffs", "load_market.py", archive, "--db", rebuilt)
            run_step("Model replayed snapshot", "model_snapshot.py", "--db", rebuilt)

        with duckdb.connect(str(rebuilt)) as connection:
            latest = connection.execute("SELECT MAX(snapshot_date) FROM fact_station_daily").fetchone()[0]
            if since > latest:
                raise ValueError(f"The requested date is later than the latest archived snapshot ({latest}).")
            connection.execute("DELETE FROM fact_station_daily WHERE snapshot_date < ?", [since])
            connection.execute("DELETE FROM fact_station_change WHERE event_at < ?", [since])
            days = connection.execute("SELECT COUNT(DISTINCT snapshot_date) FROM fact_station_daily").fetchone()[0]
            events = connection.execute("SELECT COUNT(*) FROM fact_station_change").fetchone()[0]
            cursor = connection.execute("SELECT event_cursor FROM incremental_state").fetchone()[0]
        if os.name == "nt":
            rebuilt.rename(db)  # Windows rename fails if the destination exists.
        else:
            os.link(rebuilt, db)
    print(f"Backfill complete since {since}: {days} snapshot day(s), {events} events, cursor {cursor}.")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--since", required=True, type=date.fromisoformat, help="Inclusive first output date (YYYY-MM-DD).")
    parser.add_argument("--snapshot", required=True, type=Path)
    parser.add_argument("--bootstrap-capture", required=True, type=Path, help="Zero-event market capture matching the national snapshot.")
    parser.add_argument("--archives", required=True, type=Path, help="Directory containing the full chain of daily captures.")
    parser.add_argument("--db", required=True, type=Path, help="Path for a new DuckDB database.")
    parser.add_argument("--history-capture", type=Path, help="Optional archived event history from before the baseline.")
    args = parser.parse_args()
    try:
        backfill(args.since, args.snapshot, args.bootstrap_capture, args.archives, args.db.resolve(), args.history_capture)
    except subprocess.CalledProcessError as exc:
        parser.exit(1, f"Backfill stopped at {Path(exc.cmd[1]).name} (exit {exc.returncode}).\n")
    except (KeyError, OSError, TypeError, ValueError, duckdb.Error) as exc:
        parser.exit(1, f"Backfill failed: {exc}\n")


if __name__ == "__main__":
    main()
