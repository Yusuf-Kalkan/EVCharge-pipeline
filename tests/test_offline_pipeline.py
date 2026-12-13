import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import duckdb

from demo import NEXT_VERSION, event, invoke, market_capture, prepare_demo, replay_delta, station


class OfflinePipelineTest(unittest.TestCase):
    def setUp(self):
        temporary = self.enterContext(tempfile.TemporaryDirectory())
        self.root = Path(temporary) / "pipeline"
        self.db, self.snapshot = prepare_demo(self.root)

    def test_event_replay_removal_and_daily_history(self):
        replay_delta(self.root, self.db, self.snapshot)
        replay_delta(self.root, self.db, self.snapshot)
        with duckdb.connect(str(self.db), read_only=True) as c:
            self.assertEqual(c.execute("SELECT event_cursor FROM incremental_state").fetchone(), (13,))
            self.assertEqual(c.execute("SELECT station_id FROM stg_station ORDER BY 1").fetchall(), [(1,), (3,)])
            self.assertEqual(c.execute("SELECT station_id FROM station_inactive").fetchall(), [(2,)])
            self.assertEqual(c.execute("SELECT COUNT(*) FROM stg_socket WHERE station_id=2").fetchone(), (0,))
            self.assertEqual(c.execute("SELECT COUNT(*) FROM fact_station_change").fetchone(), (3,))
            self.assertEqual(c.execute("SELECT COUNT(*) FROM dim_station WHERE station_id=1").fetchone(), (2,))
            self.assertEqual(c.execute("SELECT COUNT(*) FROM fact_station_daily").fetchone(), (4,))
            self.assertEqual(c.execute("SELECT min_energy_cost_tl, max_energy_cost_tl FROM mart_tariff_cost_30kwh").fetchone(), (300, 360))

        export = self.root / "warehouse"
        invoke("export_parquet.py", "--warehouse", "--db", self.db, "--since", "2026-11-30", "--output-dir", export)
        manifest = json.loads((export / "manifest.json").read_text(encoding="utf-8"))
        self.assertEqual(manifest["row_counts"]["fact_station_daily"], 2)
        self.assertEqual(manifest["row_counts"]["fact_station_change"], 3)
        self.assertEqual(manifest["row_counts"]["dim_date"], 2)
        self.assertEqual(manifest["row_counts"]["fact_tariff"], 1)
        pattern = str(export / "fact_station_daily/year_month=*/*.parquet")
        with duckdb.connect() as c:
            self.assertEqual(c.execute(
                "SELECT DISTINCT snapshot_date::VARCHAR, year_month FROM read_parquet(?, hive_partitioning=true)",
                [pattern],
            ).fetchall(), [("2026-11-30", "2026-11")])

    def test_failed_quality_gate_keeps_old_state_and_cursor(self):
        invalid = station(1, True, 150)
        invalid["soket_sayisi"] = -1
        delta = self.root / "invalid"
        market_capture(delta, NEXT_VERSION, 11, 10, [event(11, 1, "degisti", invalid)])
        with self.assertRaises(subprocess.CalledProcessError) as error:
            invoke("apply_incremental.py", delta, "--db", self.db, capture_output=True, text=True)
        self.assertIn("G2 rejected", error.exception.stderr)
        with duckdb.connect(str(self.db), read_only=True) as c:
            self.assertEqual(c.execute("SELECT event_cursor FROM incremental_state").fetchone(), (10,))
            self.assertEqual(c.execute("SELECT socket_count FROM stg_station WHERE station_id=1").fetchone(), (1,))
            self.assertEqual(c.execute("SELECT COUNT(*) FROM fact_station_change").fetchone(), (0,))

    def test_manifest_checksums_and_partitioned_export(self):
        export = self.root / "parquet"
        invoke("export_parquet.py", "--db", self.db, "--snapshot", self.snapshot, "--output-dir", export)
        pattern = str(export / "fact_station_daily/year_month=*/*.parquet")
        with duckdb.connect() as c:
            self.assertEqual(c.execute(
                "SELECT year_month, COUNT(*) FROM read_parquet(?, hive_partitioning=true) GROUP BY 1",
                [pattern],
            ).fetchall(), [("2026-11", 2)])
        raw = self.snapshot / "raw/stations_page_1.json"
        raw.write_bytes(raw.read_bytes() + b" ")
        with self.assertRaises(subprocess.CalledProcessError) as error:
            invoke("validate_raw.py", self.snapshot, capture_output=True, text=True)
        self.assertIn("SHA-256 mismatch", error.exception.stderr)

    def test_backfill_filters_history_and_rejects_a_cursor_gap(self):
        replay_delta(self.root, self.db, self.snapshot)
        archives = self.root / "archives"
        archives.mkdir()
        (self.root / "delta_capture").rename(archives / "delta")
        common = (
            "--since", "2026-11-30", "--snapshot", self.snapshot,
            "--bootstrap-capture", self.root / "seed_capture", "--archives", archives,
        )
        rebuilt = self.root / "rebuilt.duckdb"
        invoke("backfill.py", *common, "--db", rebuilt)
        with duckdb.connect(str(rebuilt), read_only=True) as c:
            self.assertEqual(c.execute("SELECT DISTINCT snapshot_date::VARCHAR FROM fact_station_daily").fetchall(), [("2026-11-30",)])
            self.assertEqual(c.execute("SELECT COUNT(*) FROM fact_station_change").fetchone(), (3,))
            self.assertEqual(c.execute("SELECT event_cursor FROM incremental_state").fetchone(), (13,))
        with duckdb.connect(str(self.db), read_only=True) as c:
            self.assertEqual(c.execute("SELECT COUNT(DISTINCT snapshot_date) FROM fact_station_daily").fetchone(), (2,))

        market_capture(archives / "gap", "2026-12-01T00:00:00", 15, 15, [])
        missing = self.root / "failed.duckdb"
        with self.assertRaises(subprocess.CalledProcessError) as error:
            invoke("backfill.py", *common, "--db", missing, capture_output=True, text=True)
        self.assertIn("expected cursor 13, found 15", error.exception.stderr)
        self.assertFalse(missing.exists())

    def test_demo_builds_core_before_market_and_station_history(self):
        core = {"fact_station_daily", "dim_date", "dim_location", "dim_operator"}
        market = {"fact_station_change", "fact_tariff"}
        demo = Path(__file__).resolve().parents[1] / "demo.py"
        for stage, tables, expected_rows in (("core", core, 2), ("market", core | market, 4)):
            with self.subTest(stage=stage):
                output = self.root / stage
                subprocess.run([sys.executable, str(demo), "--stage", stage, "--output-dir", str(output)], check=True)
                manifest = json.loads((output / "warehouse/manifest.json").read_bytes())
                self.assertEqual(set(manifest["row_counts"]), tables)
                self.assertEqual(manifest["row_counts"]["fact_station_daily"], expected_rows)
                with duckdb.connect(str(output / "fixture.duckdb"), read_only=True) as c:
                    self.assertEqual(c.execute("""
                        SELECT table_name FROM information_schema.tables
                        WHERE table_name = 'dim_station'
                    """).fetchall(), [])
                    self.assertEqual(c.execute("SELECT SUM(station_count) FROM mart_daily_network").fetchone(), (expected_rows,))
