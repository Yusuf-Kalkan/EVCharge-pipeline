"""Archive tariffs and the change feed after a validated EVCharge snapshot."""

import argparse
import hashlib
import json
import os
from datetime import datetime
from pathlib import Path

from extract_snapshot import SnapshotClient, get_version
from extract_stations import write_atomic
from validate_raw import validate_run

TARIFFS_URL = "https://api.veriapi.pro/v1/sarj/fiyatlar"
EVENTS_URL = "https://api.veriapi.pro/v1/sarj/degisenler"
EVENT_LIMIT = 500
REQUEST_BUDGET = 40


def archive(client: SnapshotClient, name: str, body: bytes, count: int) -> None:
    file = f"raw/{name}.json"
    write_atomic(client.run_dir / file, body)
    client.manifest["files"].append({
        "file": file, "record_count": count,
        "size_bytes": len(body), "sha256": hashlib.sha256(body).hexdigest(),
    })
    client.save_manifest()


def capture(client: SnapshotClient, baseline: str) -> tuple[int, int]:
    source_version = get_version(client)
    tariffs_body = client.request(TARIFFS_URL, {}, cost=2)
    tariffs = json.loads(tariffs_body)["veri"]["isletmeciler"]
    if not isinstance(tariffs, list) or any(not isinstance(item, dict) for item in tariffs):
        raise ValueError("Invalid tariff list returned by VeriApi.Pro.")
    archive(client, "tariffs", tariffs_body, len(tariffs))

    cursor = client.manifest.get("start_event_cursor")
    event_count = 0
    page_no = 1
    while True:
        params = {"limit": EVENT_LIMIT, "ayrinti": "true"}
        if cursor is None:
            params["sonra"] = baseline
        else:
            params["son_no"] = cursor
        body = client.request(EVENTS_URL, params, cost=2)
        data = json.loads(body)["veri"]
        if client.manifest.get("start_event_cursor") is not None and data.get("son_karsilastirma") != source_version:
            raise ValueError("Change feed and station list report different source versions.")
        if data.get("tam_liste_gerekli") is True:
            raise ValueError("Change feed requires a replacement national snapshot.")
        if data.get("tam_liste_gerekli") is not False:
            raise ValueError("Change feed did not declare whether a snapshot is required.")

        events = data["olaylar"]
        next_cursor = data["son_no"]
        more = data["devami_var"]
        event_ids = [event["no"] for event in events]
        if (
            type(next_cursor) is not int or next_cursor < 0
            or type(more) is not bool
            or any(type(event_id) is not int or event_id <= (cursor or 0) for event_id in event_ids)
            or event_ids != sorted(set(event_ids))
            or (event_ids and next_cursor < event_ids[-1])
            or (cursor is not None and next_cursor < cursor)
            or (more and (not event_ids or next_cursor <= (cursor or 0)))
        ):
            raise ValueError("Change feed returned an invalid event sequence or cursor.")

        archive(client, f"events_page_{page_no}", body, len(events))
        event_count += len(events)
        cursor = next_cursor
        if not more:
            break
        page_no += 1

    if get_version(client) != source_version:
        raise ValueError("Station source version changed during change-feed capture.")
    client.manifest.update(
        complete=True, source_version=source_version, next_event_cursor=cursor,
        event_count=event_count, tariff_operator_count=len(tariffs),
    )
    client.save_manifest()
    return len(tariffs), event_count


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    event_start = parser.add_mutually_exclusive_group()
    event_start.add_argument(
        "--events-after", type=datetime.fromisoformat,
        help="Archive historical events after this source timestamp, before the snapshot baseline.",
    )
    event_start.add_argument(
        "--cursor", type=int, help="Fetch changes after the last committed event number.",
    )
    args = parser.parse_args()
    if args.cursor is not None and args.cursor < 0:
        parser.error("--cursor must be nonnegative.")
    try:
        import requests
        from dotenv import load_dotenv

        validate_run(args.snapshot)
        snapshot = json.loads((args.snapshot / "manifest.json").read_bytes())
        if snapshot.get("kind") != "national_snapshot" or not snapshot.get("source_version"):
            raise ValueError("Expected a national snapshot manifest with its source version.")
        snapshot_version = snapshot["source_version"]
        baseline = snapshot_version
        if args.events_after is not None:
            if args.events_after.tzinfo is not None or args.events_after >= datetime.fromisoformat(snapshot_version):
                raise ValueError("Use a source timestamp without an offset, earlier than the snapshot.")
            baseline = args.events_after.isoformat(timespec="seconds")

        load_dotenv(Path.cwd() / ".env")
        api_key = os.getenv("VERIAPI_KEY", "").strip()
        if not api_key:
            raise ValueError("Set VERIAPI_KEY in the environment or in .env.")

        args.output_dir.mkdir(parents=True, exist_ok=False)
        manifest = {
            "kind": "market_capture", "complete": False,
            "baseline_version": baseline, "snapshot_version": snapshot_version,
            "start_event_cursor": args.cursor,
            "reserved_units": 0, "files": [],
        }
        with requests.Session() as session:
            client = SnapshotClient(session, api_key, args.output_dir, manifest, REQUEST_BUDGET)
            client.save_manifest()
            operators, events = capture(client, baseline)
    except (AttributeError, ImportError, KeyError, OSError, TypeError, ValueError) as exc:
        parser.exit(1, f"Market capture stopped: {exc}\n")

    print(f"Market capture complete: {operators} tariff operators, {events} change events.")


if __name__ == "__main__":
    main()
