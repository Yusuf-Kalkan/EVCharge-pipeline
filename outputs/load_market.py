"""Validate a market capture and load published tariff bands into DuckDB."""

import argparse
import hashlib
import json
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path


def read_capture(run_dir: Path) -> tuple[dict, dict, list[dict]]:
    manifest = json.loads((run_dir / "manifest.json").read_bytes())
    if manifest.get("kind") != "market_capture" or manifest.get("complete") is not True:
        raise ValueError("Expected a complete market capture.")

    files = manifest["files"]
    if not isinstance(files, list) or len(files) < 2:
        raise ValueError("Expected the tariff file and at least one event page.")

    tariffs = None
    events = []
    event_cursor = None
    for index, entry in enumerate(files):
        expected = "raw/tariffs.json" if index == 0 else f"raw/events_page_{index}.json"
        if entry["file"] != expected:
            raise ValueError(f"Expected {expected} in the market manifest.")
        body = (run_dir / expected).read_bytes()
        if len(body) != entry["size_bytes"] or hashlib.sha256(body).hexdigest() != entry["sha256"]:
            raise ValueError(f"{expected} does not match its recorded size and checksum.")
        payload = json.loads(body, parse_float=Decimal)
        data = payload["veri"]
        if index == 0:
            tariffs = payload
            records = data["isletmeciler"]
        else:
            if data["tam_liste_gerekli"] is not False or data["devami_var"] is not (index < len(files) - 1):
                raise ValueError(f"Unexpected change-feed pagination status in {expected}.")
            records = data["olaylar"]
            event_cursor = data["son_no"]
        if not isinstance(records, list) or len(records) != entry["record_count"]:
            raise ValueError(f"{expected} does not match its recorded count.")
        if index > 0:
            events.extend(records)

    if (
        len(events) != manifest["event_count"]
        or event_cursor != manifest["next_event_cursor"]
        or len(tariffs["veri"]["isletmeciler"]) != manifest["tariff_operator_count"]
    ):
        raise ValueError("Market capture totals or cursor do not match the manifest.")
    return manifest, tariffs, events


def optional_date(value: str | None) -> date | None:
    return date.fromisoformat(value) if value is not None else None


def tariff_rows(payload: dict) -> list[tuple]:
    updated = date.fromisoformat(payload["guncelleme"])
    rows = []
    operators = set()
    for operator in payload["veri"]["isletmeciler"]:
        code = operator["kod"]
        if not isinstance(code, str) or not code.strip() or code in operators:
            raise ValueError("Missing or duplicate tariff operator code.")
        operators.add(code)
        verified = optional_date(operator.get("dogrulama"))
        effective = optional_date(operator.get("gecerlilik"))
        for current_type in ("ac", "dc"):
            for number, band in enumerate(operator[current_type], start=1):
                minimum = band["tl_kwh"]
                maximum = band.get("en_cok")
                if minimum <= 0 or (maximum is not None and maximum < minimum):
                    raise ValueError(f"Invalid {current_type.upper()} price band for {code}.")
                rows.append((
                    updated, code, operator.get("ad"), current_type.upper(), number,
                    band.get("ust_kw"), minimum, maximum, verified, effective,
                    operator.get("kdv_dahil"), operator.get("ek_ucret"),
                ))
    return rows


def event_rows(events: list[dict], cursor: int) -> list[tuple]:
    rows = []
    previous = 0
    for event in events:
        number, station_id, kind = event["no"], event["id"], event["tur"]
        if type(number) is not int or not previous < number <= cursor or type(station_id) is not int:
            raise ValueError("Invalid station event ID or order.")
        if kind not in ("eklendi", "degisti", "kaldirildi"):
            raise ValueError(f"Unknown station change type for event {number}.")
        operator = event.get("operator")
        attribution = "event_label" if operator else None
        if not operator:
            detail = event.get("kayit") or {}
            operator = (detail.get("operator") or {}).get("ad")
            attribution = "station_detail" if operator else None
        if operator is not None and not isinstance(operator, str):
            raise ValueError(f"Unexpected operator label for event {number}.")
        rows.append((
            number, station_id, datetime.fromisoformat(event["zaman"]),
            kind, operator, attribution,
        ))
        previous = number
    return rows


def load_market(run_dir: Path, db: Path) -> None:
    import duckdb

    manifest, payload, events = read_capture(run_dir)
    rows = tariff_rows(payload)
    changes = event_rows(events, manifest["next_event_cursor"])
    updated = date.fromisoformat(payload["guncelleme"])
    with duckdb.connect(str(db)) as connection:
        connection.execute("BEGIN TRANSACTION")
        connection.execute("""
            CREATE TABLE IF NOT EXISTS fact_tariff (
                source_updated_on DATE NOT NULL,
                operator_code VARCHAR NOT NULL,
                operator_name VARCHAR,
                current_type VARCHAR NOT NULL,
                band_number INTEGER NOT NULL,
                upper_power_kw DOUBLE,
                min_tl_per_kwh DECIMAL(12, 4) NOT NULL,
                max_tl_per_kwh DECIMAL(12, 4),
                verified_on DATE,
                effective_on DATE,
                vat_included BOOLEAN,
                occupation_fee_terms VARCHAR,
                PRIMARY KEY (source_updated_on, operator_code, current_type, band_number)
            );
            CREATE TABLE IF NOT EXISTS market_capture_log (
                tariff_sha256 VARCHAR NOT NULL,
                baseline_version VARCHAR NOT NULL,
                source_version VARCHAR NOT NULL,
                reported_event_cursor BIGINT NOT NULL,
                event_count INTEGER NOT NULL,
                PRIMARY KEY (tariff_sha256, baseline_version, source_version, reported_event_cursor)
            );
            CREATE TABLE IF NOT EXISTS fact_station_change (
                event_id BIGINT PRIMARY KEY,
                station_id BIGINT NOT NULL,
                event_at TIMESTAMP NOT NULL,
                event_type VARCHAR NOT NULL,
                operator_label VARCHAR
            )
        """)
        connection.execute("ALTER TABLE fact_station_change ADD COLUMN IF NOT EXISTS operator_attribution VARCHAR")
        connection.execute("DELETE FROM fact_tariff WHERE source_updated_on = ?", [updated])
        if rows:
            connection.executemany(
                "INSERT INTO fact_tariff VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows,
            )
        if changes:
            connection.executemany("INSERT OR REPLACE INTO fact_station_change VALUES (?, ?, ?, ?, ?, ?)", changes)
        connection.execute(
            "INSERT OR IGNORE INTO market_capture_log VALUES (?, ?, ?, ?, ?)",
            [
                manifest["files"][0]["sha256"], manifest["baseline_version"],
                manifest["source_version"], manifest["next_event_cursor"], manifest["event_count"],
            ],
        )
        connection.execute("""
            CREATE OR REPLACE VIEW mart_tariff_cost_30kwh AS
            SELECT
                operator_code, operator_name, current_type, band_number, upper_power_kw,
                30 * min_tl_per_kwh AS min_energy_cost_tl,
                30 * COALESCE(max_tl_per_kwh, min_tl_per_kwh) AS max_energy_cost_tl,
                vat_included, occupation_fee_terms, verified_on, source_updated_on
            FROM fact_tariff
            WHERE source_updated_on = (SELECT MAX(source_updated_on) FROM fact_tariff);

            CREATE OR REPLACE VIEW mart_observed_operator_changes AS
            SELECT
                CASE WHEN event_at >= DATE '2026-11-11' THEN 'post_2026-11-11'
                     ELSE 'pre_2026-11-11' END AS coverage_epoch,
                CAST(DATE_TRUNC('month', event_at) AS DATE) AS month_start,
                COALESCE(NULLIF(TRIM(operator_label), ''), 'Bilinmiyor') AS operator_label,
                COUNT(*) FILTER (WHERE event_type = 'eklendi') AS added,
                COUNT(*) FILTER (WHERE event_type = 'kaldirildi') AS removed,
                COUNT(*) FILTER (WHERE event_type = 'degisti') AS updated,
                added - removed AS net_observed_change
            FROM fact_station_change
            GROUP BY 1, 2, 3
        """)
        connection.execute("COMMIT")
    print(f"Loaded {len(rows)} tariff bands. Capture contains {manifest['event_count']} station change events.")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_dir", type=Path)
    parser.add_argument("--db", type=Path, required=True)
    args = parser.parse_args()

    try:
        import duckdb
    except ImportError:
        parser.exit(1, "Install the DuckDB Python package with python -m pip install duckdb.\n")
    try:
        load_market(args.run_dir, args.db)
    except (AttributeError, KeyError, OSError, TypeError, ValueError, duckdb.Error) as exc:
        parser.exit(1, f"Market load failed: {exc}\n")


if __name__ == "__main__":
    main()
