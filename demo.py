"""Run EVCharge from synthetic API-shaped payloads without network access."""

import argparse
import hashlib
import json
import subprocess
import sys
from pathlib import Path

import duckdb

SCRIPTS = Path(__file__).resolve().parent / "outputs"
BASELINE = "2026-11-29T00:26:26"
NEXT_VERSION = "2026-11-30T00:26:26"


def invoke(script, *args, **kwargs):
    return subprocess.run(
        [sys.executable, "-B", str(SCRIPTS / script), *map(str, args)],
        check=True, **kwargs,
    )


def save_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    content = json.dumps(value, indent=2).encode("utf-8")
    path.write_bytes(content)
    return content


def station(station_id, public, power):
    return {
        "id": station_id, "ad": f"Synthetic station {station_id}",
        "il": {"ad": "Antalya"}, "ilce": {"ad": "Fixture district"},
        "operator": {"kod": "fixture-network", "ad": "Fixture Network"},
        "kullanim": "herkese_acik" if public else "ozel",
        "enlem": 36.9, "boylam": 30.7, "soket_sayisi": 1, "en_yuksek_kw": power,
        "soketler": [{"soket_no": "1", "tip": "fixture", "akim": "DC", "kw": power, "adet": 1}],
    }


def event(number, station_id, kind, detail=None):
    return {
        "no": number, "id": station_id, "tur": kind, "kayit": detail,
        "zaman": NEXT_VERSION, "operator": "Fixture Network",
    }


def market_capture(root, version, cursor, start_cursor, events):
    tariffs = {
        "guncelleme": "2026-11-29",
        "veri": {"isletmeciler": [{
            "kod": "fixture-network", "ad": "Fixture Network",
            "ac": [], "dc": [{"ust_kw": None, "tl_kwh": 10, "en_cok": 12}],
            "dogrulama": "2026-11-29", "kdv_dahil": True,
        }]},
    }
    feed = {"veri": {
        "son_karsilastirma": version, "son_no": cursor,
        "olaylar": events, "tam_liste_gerekli": False, "devami_var": False,
    }}
    files = []
    for name, body, count in (("tariffs", tariffs, 1), ("events_page_1", feed, len(events))):
        relative = f"raw/{name}.json"
        data = save_json(root / relative, body)
        files.append({
            "file": relative, "size_bytes": len(data), "record_count": count,
            "sha256": hashlib.sha256(data).hexdigest(),
        })
    save_json(root / "manifest.json", {
        "kind": "market_capture", "complete": True, "files": files,
        "baseline_version": BASELINE, "snapshot_version": BASELINE, "source_version": version,
        "start_event_cursor": start_cursor, "next_event_cursor": cursor,
        "event_count": len(events), "tariff_operator_count": 1,
    })


def prepare_demo(root, stage="full"):
    root.mkdir(parents=True, exist_ok=False)
    db = root / "fixture.duckdb"
    snapshot = root / "national_snapshot"
    seed = root / "seed_capture"
    raw = root / "fixture_page.json"
    save_json(raw, {"guncelleme": BASELINE, "bayat": False, "veri": {
        "sayfa": 1, "limit": 100, "toplam": 2,
        "istasyonlar": [station(1, True, 150), station(2, False, 60)],
    }})
    invoke("extract_stations.py", "--fixture", raw, "--output-dir", snapshot)
    manifest = snapshot / "manifest.json"
    metadata = json.loads(manifest.read_bytes())
    metadata.update(kind="national_snapshot", source_version=BASELINE, source_total=2)
    save_json(manifest, metadata)

    invoke("load_stations.py", snapshot, "--db", db)
    if stage == "core":
        invoke("model_snapshot.py", "--db", db, "--core-only", "--snapshot", snapshot)
    else:
        market_capture(seed, BASELINE, 10, None, [])
        invoke("load_market.py", seed, "--db", db)
        invoke("apply_incremental.py", seed, "--db", db, "--bootstrap-snapshot", snapshot)
        model_options = ("--core-only",) if stage == "market" else ()
        invoke("model_snapshot.py", "--db", db, *model_options)
    return db, snapshot


def replay_delta(root, db, snapshot, *, core_only=False):
    delta = root / "delta_capture"
    if not delta.exists():
        market_capture(delta, NEXT_VERSION, 13, 10, [
            event(11, 1, "degisti", station(1, False, 150)),
            event(12, 2, "kaldirildi"),
            event(13, 3, "eklendi", station(3, True, 180)),
        ])
    if core_only:
        invoke("apply_incremental.py", delta, "--db", db)
        invoke("load_market.py", delta, "--db", db)
        invoke("model_snapshot.py", "--db", db, "--core-only")
    else:
        invoke("run_daily.py", "--db", db, "--snapshot", snapshot, "--run-dir", delta)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=Path("work/demo"))
    parser.add_argument("--stage", choices=("core", "market", "full"), default="full")
    args = parser.parse_args()
    root = args.output_dir.resolve()
    db, snapshot = prepare_demo(root, args.stage)
    if args.stage != "core":
        invoke("export_parquet.py", "--db", db, "--snapshot", snapshot, "--output-dir", root / "baseline_parquet")
        replay_delta(root, db, snapshot, core_only=args.stage == "market")
    invoke("export_parquet.py", "--warehouse", "--db", db, "--output-dir", root / "warehouse")
    with duckdb.connect(str(db), read_only=True) as connection:
        print("Latest daily network:")
        print(connection.execute("""
            SELECT province, is_public, station_count, dc_150_station_count
            FROM mart_daily_network WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM fact_station_daily)
            ORDER BY province, is_public DESC
        """).fetchall())
        if args.stage != "core":
            print("Observed station changes:", connection.execute("""
                SELECT operator_label, added, removed, updated FROM mart_observed_operator_changes
            """).fetchall())
            print("30 kWh energy cost:", connection.execute("""
                SELECT operator_name, current_type, min_energy_cost_tl, max_energy_cost_tl FROM mart_tariff_cost_30kwh
            """).fetchall())
    print(f"Demo database: {db}")


if __name__ == "__main__":
    main()
