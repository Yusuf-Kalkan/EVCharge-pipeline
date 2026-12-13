#!/usr/bin/env bash
# Run the daily DAG on a local WSL Airflow instance.
set -euo pipefail

project_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
runtime_root="${XDG_DATA_HOME:-$HOME/.local/share}/evcharge-airflow"
venv_bin="$runtime_root/venv-3.3.2/bin"
airflow="$venv_bin/airflow"
export AIRFLOW_HOME="$runtime_root/local"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__DAGS_FOLDER="$AIRFLOW_HOME/dags"
export AIRFLOW__API__HOST=127.0.0.1
export EVCHARGE_WORKSPACE="${EVCHARGE_WORKSPACE:-$project_root}"

case "${1:-}" in
    start|enable|trigger|status) ;;
    *) printf 'Usage: bash %s {start [env-file]|enable|trigger|status}\n' "$0" >&2; exit 2 ;;
esac

if [[ ! -x "$airflow" ]]; then
    printf 'Airflow is missing. Run outputs/airflow_smoke_test.sh first in the live workspace.\n' >&2
    exit 1
fi

case "$1" in
    start)
        if [[ ! -r "$EVCHARGE_WORKSPACE/work/evcharge_validated.duckdb" ||
              ! -r "$EVCHARGE_WORKSPACE/work/national_snapshot/manifest.json" ]]; then
            printf 'Expected the live DuckDB and national snapshot in %s/work.\n' "$EVCHARGE_WORKSPACE" >&2
            exit 1
        fi

        env_file="${2:-${EVCHARGE_ENV_FILE:-$EVCHARGE_WORKSPACE/.env}}"
        if [[ -r "$env_file" ]]; then
            EVCHARGE_ENV_FILE="$(realpath -- "$env_file")"
            export EVCHARGE_ENV_FILE
        elif [[ $# -gt 1 || -z "${VERIAPI_KEY:-}" ]]; then
            printf 'Set VERIAPI_KEY or pass the path to a readable .env file.\n' >&2
            exit 1
        else
            unset EVCHARGE_ENV_FILE
        fi

        mkdir -p -- "$AIRFLOW__CORE__DAGS_FOLDER"
        cp -- "$project_root/outputs/evcharge_daily_dag.py" "$AIRFLOW__CORE__DAGS_FOLDER/"
        # Standalone starts its components by looking up airflow on PATH.
        export PATH="$venv_bin:$PATH"
        exec "$airflow" standalone
        ;;
    enable) exec "$airflow" dags unpause evcharge_daily ;;
    trigger) exec "$airflow" dags trigger evcharge_daily ;;
    status) exec "$airflow" dags list-runs evcharge_daily ;;
esac
