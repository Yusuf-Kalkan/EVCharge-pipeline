# EVCharge operations

Operating notes for the daily EVCharge batch pipeline.

The infrastructure inventory covers Türkiye. Monthly EPDK consumption adds measured demand for the national total and the published provincial observations. Antalya is the pilot area for finer-grained station usage if an authorized live feed or anonymized operator data becomes available.

## Follow one daily run

Airflow starts the job at 06:00 Türkiye time. The first task launches `outputs/run_daily.py`. The second checks that the capture cursor, tariffs and modeled snapshot all reached DuckDB. The initial national snapshot is the starting point for the incremental feed.

| File in the repository | What to look for |
| --- | --- |
| `outputs/evcharge_daily_dag.py`, `ops/evcharge-airflow.service` | The DAG defines the schedule and the two tasks. The Linux service keeps Airflow running on EC2. |
| `outputs/extract_snapshot.py`, `outputs/validate_raw.py`, `outputs/load_stations.py` | Download and check the initial national JSON pages, then load stations and sockets into staging tables. |
| `outputs/run_daily.py`, `outputs/capture_market.py` | Read the last committed event number. Download later changes and published tariffs into the raw archive for that run. |
| `outputs/apply_incremental.py`, `outputs/load_market.py` | Apply station changes, save the new cursor and load tariffs. |
| `outputs/model_snapshot.py`, `outputs/serving_queries.sql` | Build the fact and dimension tables, then answer the three stakeholder questions. |
| `outputs/export_parquet.py`, `outputs/backfill.py` | Write partitioned Parquet and rebuild a date range in a separate DuckDB file. Both run on demand. |
| `outputs/refresh_epdk_monthly.py`, `outputs/load_epdk_monthly.py` | Load provincial and national energy totals from the monthly EPDK supplement on demand. |
| `demo.py`, `tests/` | Run the same pipeline with a small fixture and check it from a clean checkout. The GitHub Actions workflow is in `.github/workflows/evcharge-ci.yml` at the repository root. |

On EC2, the project lives in `~/EVCharge-pipeline`. The daily captures are in `work/daily_runs/`, the initial JSON pages are in `work/national_snapshot/`, and the analytics database is `work/evcharge_validated.duckdb`. GitHub contains the code, SQL and tests. The API key and the live data stay on the machine running the pipeline.

## Run the offline demo

Use Python 3.12 and run these commands from the repository root.

```bash
python -m pip install -r requirements.txt
python demo.py
python -m pytest -q
```

The demo builds DuckDB and Parquet outputs from synthetic API-shaped input. It starts with two stations, models a second day with an addition, an update and a removal, then queries the resulting daily network. Use `python demo.py --output-dir work/demo_again` for another independent run. GitHub Actions runs the same offline tests on pushes and pull requests.

### Transformation build order

Run the three demo stages in order. Each replays the same synthetic source in its own database and exports the modeled tables to Parquet.

| Stage | Command | Model and questions |
| --- | --- | --- |
| 1. Core | `python demo.py --stage core --output-dir work/demo_core` | Load the baseline and build `fact_station_daily`, `dim_date`, `dim_location` and `dim_operator`. Answer Q1 with the network mart. |
| 2. Market | `python demo.py --stage market --output-dir work/demo_market` | Add `fact_station_change` and `fact_tariff`. Replay the second day and answer Q2 and Q3 with the change and tariff marts. |
| 3. Full | `python demo.py --stage full --output-dir work/demo_full` | Add `dim_station` and replay from the baseline to preserve station revision history. This is the default pipeline model. |

The core and market stages use location and operator keys directly. Station revision keys are populated in the full stage, where the daily fact can reference the correct version of each station.

## Live baseline

Set `VERIAPI_KEY` in the environment or place it in a local `.env` file. Run these commands from this directory using a fresh `work/` folder.

```bash
python outputs/extract_snapshot.py --output-dir work/national_snapshot
python outputs/validate_raw.py work/national_snapshot
python outputs/load_stations.py work/national_snapshot --db work/evcharge_validated.duckdb --quarantine-invalid-coordinates
python outputs/capture_market.py --snapshot work/national_snapshot --output-dir work/market_20261129
python outputs/load_market.py work/market_20261129 --db work/evcharge_validated.duckdb
python outputs/apply_incremental.py work/market_20261129 --db work/evcharge_validated.duckdb --bootstrap-snapshot work/national_snapshot
python outputs/model_snapshot.py --db work/evcharge_validated.duckdb
python outputs/export_parquet.py --db work/evcharge_validated.duckdb --snapshot work/national_snapshot --output-dir work/baseline_parquet
```

Keep the snapshot and initial market capture on the same source version. Initialization checks that the initial capture contains zero changes and that the staged and quarantined station IDs reconcile with the verified snapshot. Resume an interrupted national capture by repeating its extraction command with `--resume` while the source version is still available.

For later runs, pick a new archive directory. Reuse that directory when retrying the same run.

```bash
python outputs/run_daily.py --db work/evcharge_validated.duckdb --snapshot work/national_snapshot --run-dir work/daily_runs/run_01
```

The daily command fetches changes from the committed cursor, applies them within a DuckDB transaction, loads tariffs and models the source version.

### Replay saved data from a date

Use `backfill.py` to rebuild station and market data from saved captures in a new DuckDB file. Start with the original national snapshot and its matching zero-event market capture. Supply the directory containing the complete chain of daily captures from that point.

```bash
python outputs/backfill.py --since 2026-11-30 --snapshot work/national_snapshot --bootstrap-capture work/market_20261129 --archives work/daily_runs --db work/evcharge_backfill.duckdb
```

The command replays earlier captures to recover station state, even when they predate `--since`. The output's daily station facts and change events start at the requested date, inclusive. It preserves the dimensions, tariffs and replay metadata used to explain the rebuilt state. The optional `--history-capture` accepts a saved event capture ending at or before the national snapshot. The backfill cannot reconstruct days for which no source snapshot or change archive is available. A gap in the cursor sequence or an invalid capture stops the build before the new database is published.

## Load monthly EPDK energy consumption

```bash
python outputs/load_epdk_monthly.py --db work/evcharge_validated.duckdb
```

`outputs/data/epdk_monthly.csv` includes Türkiye totals for January–October 2026, selected August province figures, and the ten published province figures from each of the September and October reports. Every row carries report and reading references. The loader upserts by reporting month and geography code. Each observation describes reported energy at commercial charging points.

```sql
SELECT month, geography_name, energy_mwh, monthly_change_pct
FROM mart_epdk_monthly_energy
WHERE geography_code IN ('TR', 'TR-07')
ORDER BY geography_code, month;
```

Provincial rows reflect the available published subset. An absent row stays absent. Month-over-month change uses the prior calendar month for the same geography. The warehouse export includes the EPDK table when it has been loaded.

To load the latest published report directly from the official catalogue, run:

```bash
python outputs/refresh_epdk_monthly.py --db work/evcharge_validated.duckdb --archive work/epdk_archive
```

Use `--month YYYY-MM` to select an older listed report. The command archives the PDF and its parsed output under the report month and SHA-256 checksum. Repeated runs reuse the validated PDF for the same official link. For a network-independent replay, supply a saved `--catalogue-file` and an already downloaded `--pdf`. You can also parse a local report directly:

```bash
python outputs/extract_epdk_pdf.py work/epdk-2026-10.pdf --report-url "https://www.epdk.gov.tr/Detay/DownloadDocument?id=2xrkWEhNWaw%3D" --output work/epdk-2026-10.csv --db work/evcharge_validated.duckdb
```

The extractor reads the national total and top-ten province chart, checks the extracted MWh values against the published shares, and records the PDF checksum and page numbers. This layout was verified against the September and October 2026 reports. A changed layout fails validation for review before loading.

## Export the modeled warehouse

```bash
python outputs/export_parquet.py --warehouse --db work/evcharge_validated.duckdb --output-dir work/warehouse
```

Daily station facts and change events are partitioned by `year_month`. Each dimension and the tariff fact is a single Parquet file. The export includes a manifest with the modeled source version and row counts.

Use `--since YYYY-MM-DD` to export station and change facts from an inclusive cutoff. The dimension and tariff files stay complete. Choose a new output directory for each export.

### Export a dated station input for corridor analysis

```bash
python outputs/export_corridor_stations.py --db work/evcharge_validated.duckdb --min-dc-kw 50 --output-dir work/corridor_snapshot
```

The exported `station_snapshot.parquet` uses the same column names as the Antalya corridor analysis. It includes public stations with at least one reported DC socket meeting the threshold. `--bbox WEST SOUTH EAST NORTH` can limit the extract to a corridor study area across province boundaries. The manifest records the source version, event cursor, filters, row count and file hash. Pin the same Parquet file and manifest when reproducing an optimization result.

## Airflow

The Airflow 3 DAG is `outputs/evcharge_daily_dag.py`. Point `EVCHARGE_WORKSPACE` at the absolute repository path and set `EVCHARGE_ENV_FILE` if credentials live outside the project. The DAG starts paused and is configured for 06.00 Europe/Istanbul, with catchup disabled.

On Linux or WSL, `bash outputs/airflow_smoke_test.sh` runs an offline Airflow test against a database copy after the live baseline setup above. The script uses an isolated Airflow environment and a recorded empty change capture.

For the live schedule, run the commands below from the live workspace in WSL after the smoke test. The first command stays open in its terminal. Run the remaining commands in a second WSL terminal after Airflow reports that it is ready.

```bash
bash outputs/airflow_local.sh start /path/to/.env
bash outputs/airflow_local.sh enable
bash outputs/airflow_local.sh trigger
bash outputs/airflow_local.sh status
```

`trigger` starts a live run immediately so you can verify both DAG tasks before the first scheduled run. The local scheduler needs WSL and the first terminal to stay running. Restart it with `start` to reuse its existing run history.

### Run daily on a Linux server

Use a Linux VM that stays on and a dedicated, unprivileged account. Clone this repository into `~/EVCharge-pipeline` and enter that directory. Put the API key in a local `.env` with mode `600`. Keep `work/` private. To retain the current cursor, stop local Airflow first, then copy `work/evcharge_validated.duckdb`, `work/national_snapshot/`, and the raw capture directories to the equivalent paths on the VM. Keep `work/market_20261129/` if you want to run the offline Airflow smoke test on the migrated database. Keep the original database as a backup and use only the VM to update the migrated copy.

With Python 3.12 and `venv` installed, set up the Airflow environment. Skip the install if the existing smoke test already installed it on this VM.

```bash
cd ~/EVCharge-pipeline
runtime="$HOME/.local/share/evcharge-airflow/venv-3.3.2"
python3.12 -m venv "$runtime"
"$runtime/bin/python" -m pip install 'apache-airflow==3.3.2' python-dotenv requests \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.3.2/constraints-3.12.txt
"$runtime/bin/python" -m pip install 'duckdb==2.0.1'

install -Dm644 ops/evcharge-airflow.service ~/.config/systemd/user/evcharge-airflow.service
sudo loginctl enable-linger "$(id -un)"
systemctl --user daemon-reload
systemctl --user enable --now evcharge-airflow.service
```

Once Airflow reports ready, enable the DAG and check a live run. The service keeps Airflow running after SSH disconnects and starts it again on boot. Use `journalctl --user -u evcharge-airflow.service` for service logs. The Airflow UI listens on the VM's loopback interface. Use SSH port forwarding if you need the UI.

```bash
bash outputs/airflow_local.sh enable
bash outputs/airflow_local.sh trigger
bash outputs/airflow_local.sh status
```

## Analytical views

| View | Question |
| --- | --- |
| `mart_daily_network` | How are stations, sockets and sites with ≥150 kW DC distributed by province and public access? |
| `mart_observed_operator_changes` | How many additions, removals and updates were observed by operator and coverage period? |
| `mart_tariff_cost_30kwh` | What energy cost range is published for a 30 kWh session by operator and power band? |

Public access uses the source's explicit `herkese_acik` class. Operator change counts describe observed feed events. Tariff ranges use published energy prices and show occupation fee terms separately.

The three queries in `outputs/serving_queries.sql` use the latest modeled snapshot, the latest month in the expanded change feed, and the latest published tariff snapshot. Run this Python snippet from the repository root after building the live database. It shows the first ten rows from each query and the physical plan for Q1.

```python
from pathlib import Path
import duckdb

with duckdb.connect("work/evcharge_validated.duckdb", read_only=True) as connection:
    queries = connection.extract_statements(Path("outputs/serving_queries.sql").read_text(encoding="utf-8"))
    for number, query in enumerate(queries, start=1):
        print(f"Q{number}")
        connection.sql(query.query).show(max_rows=10)
    print(connection.execute("EXPLAIN " + queries[0].query).fetchone()[1])
```

In the Q1 plan, DuckDB scans the station fact and location dimension, joins them by `location_key`, aggregates the network by province and access class, and uses a second join to keep the latest snapshot. It then combines the public and all-access totals by province and sorts by public sites with at least 150 kW DC.

## Quality and data handling

G1 verifies completeness, checksums, record counts and station IDs. G2 verifies staging coordinates and socket counts. Live baseline setup opts into coordinate quarantine. The offline tests check checksum failures, transactional rollback, replay deduplication, removals, dimension history and partitioned Parquet reads.

Sources: [VeriApi.Pro](https://veriapi.pro/api/sarj-istasyonu-api) and [EPDK charging market statistics](https://www.epdk.gov.tr/Detay/Icerik/3-0-222-1040/enerji-donusumusarj-hizmeti-piyasasi--istatistik). Keep credentials, raw API responses, DuckDB files and Parquet output on the machine running the pipeline. The repository includes synthetic test inputs and a small, sourced EPDK numerical transcription.

AI assistance was used for implementation, debugging and test development.
