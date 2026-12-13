"""Extract or resume a version-checked national VeriApi.Pro station snapshot."""

import argparse
import hashlib
import json
import os
import time
from pathlib import Path

from extract_stations import (
    PAGE_DELAY_SECONDS, PAGE_SIZE, STATIONS_URL, TIMEOUT_SECONDS,
    read_metadata, write_atomic, write_manifest,
)
from validate_raw import validate_run

VERSION_URL = "https://api.veriapi.pro/v1/sarj/surum"
PAGE_COST = 2
MAX_ATTEMPTS = 3
MAX_RETRY_WAIT = 60


class SnapshotClient:
    def __init__(self, session, api_key: str, run_dir: Path, manifest: dict, max_units: int):
        self.session = session
        self.headers = {"X-API-Key": api_key, "Accept": "application/json"}
        self.run_dir = run_dir
        self.manifest = manifest
        self.max_units = max_units
        self.last_request_ended = None

    def save_manifest(self) -> None:
        write_manifest(self.run_dir / "manifest.json", self.manifest)

    def request(self, url: str, params: dict, cost: int) -> bytes:
        from requests import RequestException

        for attempt in range(MAX_ATTEMPTS):
            used = self.manifest["reserved_units"]
            if used + cost > self.max_units:
                raise ValueError(f"Station request budget reached ({used}/{self.max_units} units).")
            if self.last_request_ended is not None:
                delay = self.last_request_ended + PAGE_DELAY_SECONDS - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
            if cost:
                self.manifest["reserved_units"] = used + cost
                self.save_manifest()

            retry_delay = 2 ** attempt
            try:
                response = self.session.get(
                    url, params=params, headers=self.headers,
                    timeout=TIMEOUT_SECONDS, allow_redirects=False,
                )
            except RequestException as exc:
                failure = type(exc).__name__
            else:
                status = response.status_code
                if status == 200:
                    return response.content
                failure = f"HTTP {status}"
                if status != 429 and not 500 <= status < 600:
                    raise ValueError(f"VeriApi.Pro returned {failure}.")
                retry_after = response.headers.get("Retry-After", "").strip()
                if retry_after.isdecimal():
                    retry_delay = max(retry_delay, int(retry_after))
            finally:
                self.last_request_ended = time.monotonic()

            if attempt == MAX_ATTEMPTS - 1 or retry_delay > MAX_RETRY_WAIT:
                raise ValueError(f"VeriApi.Pro request stopped after {failure}.")
            time.sleep(retry_delay)

        raise RuntimeError("Station request attempts exhausted.")


def get_version(client: SnapshotClient) -> str:
    payload = json.loads(client.request(VERSION_URL, {}, cost=0))
    version = payload["veri"]["istasyon_surum"]
    if not isinstance(version, str) or not version or payload.get("bayat") is not False:
        raise ValueError("The station source version is missing or stale.")
    return version


def inspect_page(body: bytes, expected: int, version: str, total: int | None, seen_ids: set[int]) -> dict:
    page, page_total, ids = read_metadata(body)
    payload = json.loads(body)
    if payload.get("bayat") is not False or payload.get("guncelleme") != version:
        raise ValueError(f"Page {expected}: stale data or source version changed.")
    if page != expected or payload["veri"].get("limit") != PAGE_SIZE:
        raise ValueError(f"Page {expected}: unexpected pagination metadata.")
    if total is not None and page_total != total:
        raise ValueError(f"Page {expected}: source total changed from {total} to {page_total}.")
    remaining = max(0, page_total - (page - 1) * PAGE_SIZE)
    if len(ids) != min(PAGE_SIZE, remaining):
        raise ValueError(f"Page {expected}: record count does not match the source total.")
    page_ids = set(ids)
    if len(page_ids) != len(ids) or not page_ids.isdisjoint(seen_ids):
        raise ValueError(f"Page {expected}: duplicate station IDs.")
    seen_ids.update(page_ids)
    return {
        "page": page,
        "file": f"raw/stations_page_{page}.json",
        "record_count": len(ids),
        "source_total": page_total,
        "size_bytes": len(body),
        "sha256": hashlib.sha256(body).hexdigest(),
    }


def restore_pages(run_dir: Path, manifest: dict) -> set[int]:
    seen_ids: set[int] = set()
    total = manifest["source_total"]
    expected_pages = max(1, (total + PAGE_SIZE - 1) // PAGE_SIZE) if total is not None else 0
    entries = manifest["pages"]
    if manifest["requested_page_count"] != expected_pages or len(entries) > expected_pages:
        raise ValueError("Snapshot checkpoint has an invalid page count.")
    for number, entry in enumerate(entries, start=1):
        body = (run_dir / f"raw/stations_page_{number}.json").read_bytes()
        actual = inspect_page(body, number, manifest["source_version"], total, seen_ids)
        if entry != actual:
            raise ValueError(f"Page {number}: checkpoint no longer matches the raw file.")
    return seen_ids


def extract_snapshot(client: SnapshotClient) -> None:
    manifest = client.manifest
    seen_ids = restore_pages(client.run_dir, manifest)
    version = get_version(client)
    saved_version = manifest["source_version"]
    if saved_version is not None and saved_version != version:
        raise ValueError("Station source version changed. Start the snapshot in a new directory.")
    manifest["source_version"] = version
    client.save_manifest()

    pages = manifest["pages"]
    number = len(pages) + 1
    while number <= (manifest["requested_page_count"] or 1):
        body = client.request(STATIONS_URL, {"sayfa": number, "limit": PAGE_SIZE}, cost=PAGE_COST)
        entry = inspect_page(body, number, version, manifest["source_total"], seen_ids)
        if manifest["source_total"] is None:
            total = entry["source_total"]
            manifest["source_total"] = total
            manifest["requested_page_count"] = max(1, (total + PAGE_SIZE - 1) // PAGE_SIZE)
        write_atomic(client.run_dir / entry["file"], body)
        pages.append(entry)
        client.save_manifest()
        print(f"Page {number}/{manifest['requested_page_count']}: {entry['record_count']} records.", flush=True)

        remaining = manifest["requested_page_count"] - number
        if remaining * PAGE_COST + manifest["reserved_units"] > client.max_units:
            raise ValueError("Completing this snapshot would exceed the station request budget.")
        number += 1

    if get_version(client) != version:
        raise ValueError("Station source version changed before the final check.")
    if len(seen_ids) != manifest["source_total"]:
        raise ValueError("Snapshot record count does not match the source total.")
    manifest["complete"] = True
    client.save_manifest()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--resume", action="store_true", help="Continue a saved snapshot with the same source version.")
    parser.add_argument("--max-units", type=int, default=440, help="Station request budget for this snapshot, up to 450.")
    args = parser.parse_args()
    if not PAGE_COST <= args.max_units <= 450:
        parser.error("--max-units must be between 2 and 450.")

    try:
        import requests
        from dotenv import load_dotenv

        run_dir = args.output_dir
        if args.resume:
            manifest = json.loads((run_dir / "manifest.json").read_bytes())
            if manifest.get("kind") != "national_snapshot":
                raise ValueError("The manifest is not a national snapshot checkpoint.")
            if manifest["complete"] is True:
                pages, records = validate_run(run_dir)
                print(f"Snapshot already complete: {pages} pages, {records} stations.")
                return

        load_dotenv(Path.cwd() / ".env")
        api_key = os.getenv("VERIAPI_KEY", "").strip()
        if not api_key:
            raise ValueError("Set VERIAPI_KEY in the environment or in .env.")

        if not args.resume:
            run_dir.mkdir(parents=True, exist_ok=False)
            manifest = {
                "kind": "national_snapshot", "source": "live", "source_version": None,
                "complete": False, "source_total": None, "requested_page_count": 0,
                "reserved_units": 0, "pages": [],
            }

        with requests.Session() as session:
            client = SnapshotClient(session, api_key, run_dir, manifest, args.max_units)
            client.save_manifest()
            extract_snapshot(client)
    except (AttributeError, ImportError, KeyError, OSError, TypeError, ValueError) as exc:
        parser.exit(1, f"Snapshot stopped: {exc}\n")

    print(f"Snapshot complete: {manifest['requested_page_count']} pages, {manifest['source_total']} stations.")


if __name__ == "__main__":
    main()
