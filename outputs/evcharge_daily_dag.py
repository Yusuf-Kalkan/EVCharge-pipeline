"""Airflow 3 DAG for the EVCharge daily pipeline."""

import hashlib
import json
import os
import re
import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path

import pendulum
from airflow.sdk import dag, get_current_context, task


def run_paths() -> tuple[Path, Path, bool]:
    context = get_current_context()
    configured_workspace = os.environ.get("EVCHARGE_WORKSPACE")
    if not configured_workspace:
        raise ValueError("Set EVCHARGE_WORKSPACE to the EVCharge project directory.")
    workspace = Path(configured_workspace).resolve()

    conf = context["dag_run"].conf or {}
    archive_name = conf.get("archive_name")
    replay = archive_name is not None
    if replay:
        if not isinstance(archive_name, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", archive_name):
            raise ValueError("archive_name must contain only letters, digits, underscores or hyphens.")
    else:
        archive_name = hashlib.sha256(context["run_id"].encode()).hexdigest()

    return workspace, workspace / "work" / "daily_runs" / archive_name, replay


@dag(
    dag_id="evcharge_daily",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 11, 29, tz="Europe/Istanbul"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["evcharge"],
)
def evcharge_daily():
    @task(execution_timeout=timedelta(minutes=10))
    def run_pipeline() -> None:
        workspace, archive, replay = run_paths()
        if replay and not (archive / "manifest.json").is_file():
            raise ValueError(f"Replay archive does not contain a manifest: {archive}")

        work = workspace / "work"
        command = [
            sys.executable, str(workspace / "outputs" / "run_daily.py"),
            "--db", str(work / "evcharge_validated.duckdb"),
            "--snapshot", str(work / "national_snapshot"),
            "--run-dir", str(archive),
        ]
        env_file = os.environ.get("EVCHARGE_ENV_FILE")
        if env_file:
            command.extend(["--env-file", env_file])
        subprocess.run(command, cwd=workspace, check=True)

    @task(execution_timeout=timedelta(minutes=2))
    def verify_outputs() -> None:
        import duckdb

        workspace, archive, _ = run_paths()
        content = (archive / "manifest.json").read_bytes()
        manifest = json.loads(content)
        if manifest.get("complete") is not True:
            raise ValueError("The capture manifest is incomplete.")
        cursor = manifest["next_event_cursor"]
        version = datetime.fromisoformat(manifest["source_version"])
        capture_id = hashlib.sha256(content).hexdigest()

        db = workspace / "work" / "evcharge_validated.duckdb"
        with duckdb.connect(str(db), read_only=True) as connection:
            applied = connection.execute(
                "SELECT end_cursor FROM applied_change_capture WHERE capture_id = ?", [capture_id],
            ).fetchone()
            tariffs = connection.execute("""
                SELECT 1 FROM market_capture_log
                WHERE tariff_sha256 = ? AND baseline_version = ? AND source_version = ?
                    AND reported_event_cursor = ?
            """, [
                manifest["files"][0]["sha256"], manifest["baseline_version"],
                manifest["source_version"], cursor,
            ]).fetchone()
            modeled = connection.execute(
                "SELECT station_count FROM modeled_station_snapshot WHERE source_version = ?", [version],
            ).fetchone()
        if applied != (cursor,) or tariffs is None or modeled is None:
            raise ValueError("The change capture, tariff load, or daily model is missing from DuckDB.")
        print(f"Verified source {version.isoformat()}, cursor {cursor}, {modeled[0]} modeled stations.")

    run_pipeline() >> verify_outputs()


evcharge_daily_dag = evcharge_daily()
