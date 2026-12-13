#!/usr/bin/env bash
# Run the Airflow DAG once against an offline copy of the current DuckDB database.
set -euo pipefail

project_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
runtime_root="${XDG_DATA_HOME:-$HOME/.local/share}/evcharge-airflow"
airflow_version="3.3.2"
venv="$runtime_root/venv-$airflow_version"
mkdir -p "$runtime_root"

if [[ ! -x "$venv/bin/python" ]]; then
    python3 -m venv "$venv"
fi
python_bin="$venv/bin/python"
if ! "$python_bin" -c 'import airflow, duckdb, dotenv, requests, sys; sys.exit(airflow.__version__ != sys.argv[1])' "$airflow_version" 2>/dev/null; then
    python_version="$("$python_bin" -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
    constraints="https://raw.githubusercontent.com/apache/airflow/constraints-$airflow_version/constraints-$python_version.txt"
    "$python_bin" -m pip install --constraint "$constraints" \
        "apache-airflow==$airflow_version" duckdb python-dotenv requests
fi

scratch="$(mktemp -d "$runtime_root/smoke.XXXXXX")"
export AIRFLOW_HOME="$scratch/airflow"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__DAGS_FOLDER="$AIRFLOW_HOME/dags"
export EVCHARGE_WORKSPACE="$scratch"
unset EVCHARGE_ENV_FILE

mkdir -p "$AIRFLOW_HOME/dags" "$scratch/work/daily_runs"
ln -s "$project_root/outputs" "$scratch/outputs"
ln -s "$project_root/work/national_snapshot" "$scratch/work/national_snapshot"
cp "$project_root/outputs/evcharge_daily_dag.py" "$AIRFLOW_HOME/dags/"
cp "$project_root/work/evcharge_validated.duckdb" "$scratch/work/evcharge_validated.duckdb"
cp -R "$project_root/work/market_20261129" "$scratch/work/daily_runs/smoke"

"$python_bin" - "$scratch" <<'PYTHON'
import hashlib
import json
import sys
from pathlib import Path

import duckdb

root = Path(sys.argv[1])
with duckdb.connect(str(root / "work/evcharge_validated.duckdb"), read_only=True) as c:
    baseline, version, cursor = c.execute(
        "SELECT snapshot_version, source_version, event_cursor FROM incremental_state"
    ).fetchone()

archive = root / "work/daily_runs/smoke"
manifest_path = archive / "manifest.json"
manifest = json.loads(manifest_path.read_bytes())
event_path = archive / "raw/events_page_1.json"
event_payload = json.loads(event_path.read_bytes())
event_payload["veri"].update(
    son_karsilastirma=version, son_no=cursor, toplam=0, olaylar=[], devami_var=False,
)
body = json.dumps(event_payload, ensure_ascii=False).encode("utf-8")
event_path.write_bytes(body)
manifest["files"][1].update(
    size_bytes=len(body), sha256=hashlib.sha256(body).hexdigest(), record_count=0,
)
manifest.update(
    baseline_version=baseline, snapshot_version=baseline, source_version=version,
    start_event_cursor=cursor, next_event_cursor=cursor, event_count=0, reserved_units=0,
)
manifest_path.write_text(json.dumps(manifest, ensure_ascii=False), encoding="utf-8")
PYTHON

"$venv/bin/airflow" db migrate
"$venv/bin/airflow" dags test evcharge_daily --conf '{"archive_name":"smoke"}'
printf 'Airflow smoke test finished. Logs and test database: %s\n' "$scratch"
