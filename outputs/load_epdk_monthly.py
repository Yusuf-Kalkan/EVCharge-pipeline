"""Load reported EPDK monthly charging energy with source provenance."""

import argparse
import csv
import re
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path

DEFAULT_INPUT = Path(__file__).resolve().parent / "data" / "epdk_monthly.csv"
FIELDS = ("month", "geography_code", "geography_name", "energy_mwh", "report_url", "transcription_url")

SCHEMA = """
CREATE TABLE IF NOT EXISTS fact_epdk_monthly_energy (
    month DATE NOT NULL,
    geography_code VARCHAR NOT NULL,
    geography_name VARCHAR NOT NULL,
    energy_mwh DECIMAL(16, 3) NOT NULL CHECK (energy_mwh >= 0),
    report_url VARCHAR NOT NULL,
    transcription_url VARCHAR NOT NULL,
    PRIMARY KEY (month, geography_code)
);
CREATE OR REPLACE VIEW mart_epdk_monthly_energy AS
SELECT
    current.month, current.geography_code, current.geography_name, current.energy_mwh,
    previous.energy_mwh AS previous_month_mwh,
    ROUND(100.0 * (current.energy_mwh - previous.energy_mwh) /
        NULLIF(previous.energy_mwh, 0), 2) AS monthly_change_pct,
    ROUND(100.0 * current.energy_mwh /
        NULLIF(country.energy_mwh, 0), 2) AS share_of_turkiye_pct,
    current.report_url, current.transcription_url
FROM fact_epdk_monthly_energy AS current
LEFT JOIN fact_epdk_monthly_energy AS previous
    ON previous.geography_code = current.geography_code
    AND previous.month = current.month - INTERVAL '1 month'
LEFT JOIN fact_epdk_monthly_energy AS country
    ON country.month = current.month AND country.geography_code = 'TR'
"""


def read_observations(path: Path) -> list[tuple]:
    rows = []
    seen = set()
    with path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        if tuple(reader.fieldnames or ()) != FIELDS:
            raise ValueError(f"Expected columns: {', '.join(FIELDS)}")
        for number, record in enumerate(reader, start=2):
            if None in record or any(value is None for value in record.values()):
                raise ValueError(f"Line {number}: invalid field count.")
            raw_month, code, name, raw_energy, report, transcription = (
                record[field].strip() for field in FIELDS
            )
            try:
                month = date.fromisoformat(raw_month)
                energy = Decimal(raw_energy)
            except (ValueError, InvalidOperation):
                raise ValueError(f"Line {number}: invalid month or energy.") from None
            if (
                month.isoformat() != raw_month or month.day != 1
                or not re.fullmatch(r"TR(?:-(?:0[1-9]|[1-7][0-9]|8[01]))?", code)
                or not name or not energy.is_finite() or energy < 0
                or not report.startswith("https://") or not transcription.startswith("https://")
            ):
                raise ValueError(f"Line {number}: invalid geography, period, energy or provenance.")
            key = (month, code)
            if key in seen:
                raise ValueError(f"Line {number}: duplicate month and geography {key}.")
            seen.add(key)
            rows.append((month, code, name, energy, report, transcription))
    if not rows:
        raise ValueError("No published observations found.")
    return rows


def load_monthly(db: Path, source: Path) -> int:
    import duckdb

    rows = read_observations(source)
    with duckdb.connect(str(db)) as connection:
        connection.execute("BEGIN TRANSACTION")
        connection.execute(SCHEMA)
        connection.executemany(
            "INSERT OR REPLACE INTO fact_epdk_monthly_energy VALUES (?, ?, ?, ?, ?, ?)", rows,
        )
        inconsistent = connection.execute("""
            SELECT p.month
            FROM fact_epdk_monthly_energy AS p
            LEFT JOIN fact_epdk_monthly_energy AS n ON n.month = p.month AND n.geography_code = 'TR'
            WHERE p.geography_code <> 'TR'
            GROUP BY p.month, n.energy_mwh
            HAVING n.energy_mwh IS NULL OR SUM(p.energy_mwh) > n.energy_mwh
            LIMIT 1
        """).fetchone()
        if inconsistent:
            raise ValueError(f"Province data exceeds or lacks the national total for {inconsistent[0]}.")
        connection.execute("COMMIT")
    return len(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True)
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT)
    args = parser.parse_args()
    try:
        import duckdb
    except ImportError:
        parser.exit(1, "Install the DuckDB Python package with python -m pip install duckdb.\n")
    try:
        count = load_monthly(args.db, args.input)
    except (OSError, ValueError, duckdb.Error) as exc:
        parser.exit(1, f"EPDK monthly load failed: {exc}\n")
    print(f"Loaded {count} EPDK monthly observations into {args.db}.")


if __name__ == "__main__":
    main()
