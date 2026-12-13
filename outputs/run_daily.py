"""Run the EVCharge incremental capture, load and model as one pipeline."""

import argparse
import json
import os
import subprocess
import sys
import tempfile
from contextlib import contextmanager
from pathlib import Path

from load_market import read_capture

SCRIPTS = Path(__file__).resolve().parent


@contextmanager
def daily_lock(db: Path):
    lock_path = db.with_name(f"{db.name}.daily.lock")
    with lock_path.open("a+b") as lock:
        if lock.tell() == 0:
            lock.write(b"\0")
            lock.flush()
        lock.seek(0)
        try:
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            raise ValueError(f"Another daily run holds the lock for {db}.") from exc
        yield


def run_step(label: str, script: str, *arguments: str | Path) -> None:
    print(f"[{label}]", flush=True)
    subprocess.run(
        [sys.executable, str(SCRIPTS / script), *map(str, arguments)],
        check=True,
    )


def run_daily(db: Path, snapshot: Path, run_dir: Path, env_file: Path | None = None) -> None:
    """Collect a market capture and apply it once to the modeled database."""
    import duckdb

    if not db.is_file():
        raise ValueError("Expected an initialized EVCharge database.")
    snapshot_manifest = json.loads((snapshot / "manifest.json").read_bytes())
    if snapshot_manifest.get("kind") != "national_snapshot" or snapshot_manifest.get("complete") is not True:
        raise ValueError("Expected a completed national snapshot manifest.")
    snapshot_version = snapshot_manifest["source_version"]

    db = db.resolve()
    run_dir = run_dir.resolve()
    with daily_lock(db):
        with duckdb.connect(str(db), read_only=True) as connection:
            checkpoint = connection.execute("SELECT snapshot_version, event_cursor FROM incremental_state").fetchone()
        if checkpoint is None:
            raise ValueError("Initialize the incremental checkpoint before running the daily pipeline.")
        loaded_snapshot_version, last_event_id = checkpoint
        if loaded_snapshot_version != snapshot_version:
            raise ValueError("The database and national snapshot do not match.")

        if run_dir.exists():
            # A retry should process the same capture, even if the source has changed.
            read_capture(run_dir)
            print(f"[Capture] Reusing validated archive {run_dir}", flush=True)
        else:
            if env_file is not None:
                from dotenv import load_dotenv

                if not env_file.is_file():
                    raise ValueError(f"Could not find the requested env file: {env_file}")
                load_dotenv(env_file, override=False)

            run_dir.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.TemporaryDirectory(prefix=".evcharge-capture-", dir=run_dir.parent) as temporary:
                capture_dir = Path(temporary) / "capture"
                run_step(
                    "Capture", "capture_market.py", "--snapshot", snapshot,
                    "--cursor", str(last_event_id), "--output-dir", capture_dir,
                )
                read_capture(capture_dir)
                # Publish the archive only after all pages and checksums are valid.
                capture_dir.rename(run_dir)

        run_step("Apply changes", "apply_incremental.py", run_dir, "--db", db)
        run_step("Load tariffs", "load_market.py", run_dir, "--db", db)
        run_step("Build dimensions and daily fact", "model_snapshot.py", "--db", db)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True)
    parser.add_argument("--snapshot", type=Path, required=True)
    parser.add_argument("--run-dir", type=Path, required=True, help="Directory for this run's market archive.")
    parser.add_argument("--env-file", type=Path, help="Read credentials here when a new capture is needed.")
    args = parser.parse_args()

    try:
        import duckdb
    except ImportError:
        parser.exit(1, "Install the DuckDB Python package with python -m pip install duckdb.\n")
    try:
        run_daily(args.db, args.snapshot, args.run_dir, args.env_file)
    except subprocess.CalledProcessError as exc:
        script = Path(exc.cmd[1]).name
        parser.exit(1, f"Daily run stopped at {script} (exit {exc.returncode}).\n")
    except (AttributeError, ImportError, KeyError, OSError, TypeError, ValueError, duckdb.Error) as exc:
        parser.exit(1, f"Daily run stopped: {exc}\n")
    print("Daily pipeline complete.")


if __name__ == "__main__":
    main()
