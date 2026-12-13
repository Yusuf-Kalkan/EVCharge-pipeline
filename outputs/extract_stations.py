"""Save VeriApi.Pro station pages as unchanged raw JSON with a run manifest."""

import argparse
import hashlib
import json
import os
import tempfile
import time
from pathlib import Path

STATIONS_URL = "https://api.veriapi.pro/v1/sarj/istasyonlar"
PAGE_SIZE = 100
TIMEOUT_SECONDS = 20
PAGE_DELAY_SECONDS = 3.1


def fetch_page(page: int) -> bytes:
    import requests
    from dotenv import load_dotenv

    load_dotenv(Path.cwd() / ".env")
    api_key = os.getenv("VERIAPI_KEY", "").strip()
    if not api_key:
        raise ValueError("Set VERIAPI_KEY in the environment or in .env.")

    try:
        response = requests.get(
            STATIONS_URL,
            headers={"X-API-Key": api_key, "Accept": "application/json"},
            params={"sayfa": page, "limit": PAGE_SIZE},
            timeout=TIMEOUT_SECONDS,
            allow_redirects=False,
        )
    except requests.RequestException as exc:
        raise ValueError(f"VeriApi.Pro request failed ({type(exc).__name__}).") from None

    if response.status_code != 200:
        raise ValueError(f"VeriApi.Pro returned HTTP {response.status_code}.")
    return response.content


def read_metadata(body: bytes) -> tuple[int, int, list[int]]:
    try:
        data = json.loads(body)["veri"]
        page = data["sayfa"]
        total = data["toplam"]
        stations = data["istasyonlar"]
    except (ValueError, KeyError, TypeError):
        raise ValueError("Expected veri.sayfa, veri.toplam and veri.istasyonlar.") from None

    if (
        type(page) is not int
        or page < 1
        or type(total) is not int
        or total < 0
        or not isinstance(stations, list)
        or any(not isinstance(station, dict) for station in stations)
    ):
        raise ValueError("Invalid station page metadata or records.")
    ids = [station.get("id") for station in stations]
    if any(type(station_id) is not int for station_id in ids):
        raise ValueError(f"Page {page}: expected an integer ID for every station.")
    return page, total, ids


def write_atomic(path: Path, body: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    handle = tempfile.NamedTemporaryFile(
        dir=path.parent, prefix=path.name + ".", suffix=".tmp", delete=False
    )
    temporary_path = Path(handle.name)
    try:
        with handle:
            handle.write(body)
            handle.flush()
            os.fsync(handle.fileno())
        temporary_path.replace(path)
    finally:
        temporary_path.unlink(missing_ok=True)


def write_manifest(path: Path, manifest: dict) -> None:
    body = json.dumps(manifest, indent=2).encode("utf-8") + b"\n"
    write_atomic(path, body)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--fixture", type=Path, nargs="+", help="Replay saved station pages in order.")
    source.add_argument("--page", type=int, help="Fetch one live page, starting at 1.")
    source.add_argument("--pages", type=int, choices=(1, 2), help="Fetch the first one or two live pages.")
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()

    if args.page is not None and args.page < 1:
        parser.error("--page must be at least 1.")

    if args.fixture:
        inputs = [(None, fixture) for fixture in args.fixture]
    elif args.pages:
        inputs = [(page, None) for page in range(1, args.pages + 1)]
    else:
        inputs = [(args.page, None)]

    seen_ids: set[int] = set()
    previous_page = None
    manifest_path = args.output_dir / "manifest.json"
    saved_pages = []
    manifest = {
        "source": "fixture" if args.fixture else "live",
        "requested_page_count": len(inputs),
        "complete": False,
        "pages": saved_pages,
    }
    try:
        write_manifest(manifest_path, manifest)
        for expected_page, fixture in inputs:
            if fixture is None and previous_page is not None:
                time.sleep(PAGE_DELAY_SECONDS)
            body = fixture.read_bytes() if fixture is not None else fetch_page(expected_page)
            page, total, ids = read_metadata(body)
            if expected_page is not None and page != expected_page:
                raise ValueError(f"Requested page {expected_page}, received page {page}.")
            if previous_page is not None and page != previous_page + 1:
                raise ValueError(f"Expected page {previous_page + 1} after page {previous_page}, received {page}.")

            page_ids = set(ids)
            if len(page_ids) != len(ids):
                raise ValueError(f"Page {page}: duplicate station IDs within the page.")
            overlap = len(page_ids & seen_ids)
            if overlap:
                raise ValueError(f"Page {page}: {overlap} station IDs also appear on earlier pages.")

            path = args.output_dir / "raw" / f"stations_page_{page}.json"
            write_atomic(path, body)
            saved_pages.append({
                "page": page,
                "file": path.relative_to(args.output_dir).as_posix(),
                "record_count": len(ids),
                "source_total": total,
                "size_bytes": len(body),
                "sha256": hashlib.sha256(body).hexdigest(),
            })
            write_manifest(manifest_path, manifest)
            seen_ids.update(page_ids)
            previous_page = page
            print(f"Page {page}: {len(ids)} records, {total} reported total. Saved to {path}", flush=True)

        manifest["complete"] = True
        write_manifest(manifest_path, manifest)
    except (ValueError, OSError, ImportError) as exc:
        parser.exit(1, f"Extraction failed: {exc}\n")

    if len(inputs) > 1:
        print(f"{len(inputs)} pages saved, {len(seen_ids)} unique station IDs.")
    print(f"Manifest saved to {manifest_path}")


if __name__ == "__main__":
    main()
