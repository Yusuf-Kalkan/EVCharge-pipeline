"""Validate an EVCharge raw run before loading it."""

import argparse
import hashlib
import json
from pathlib import Path

from extract_stations import read_metadata


def validate_run(run_dir: Path) -> tuple[int, int]:
    manifest = json.loads((run_dir / "manifest.json").read_bytes())
    if not isinstance(manifest, dict) or manifest.get("complete") is not True:
        raise ValueError("Manifest does not mark the run complete.")

    pages = manifest.get("pages")
    requested_count = manifest.get("requested_page_count")
    if (
        type(requested_count) is not int
        or requested_count < 1
        or not isinstance(pages, list)
        or len(pages) != requested_count
    ):
        raise ValueError("Manifest page list does not match the requested page count.")

    previous = None
    seen_ids: set[int] = set()
    for entry in pages:
        if not isinstance(entry, dict):
            raise ValueError("Invalid page entry in manifest.")
        page = entry.get("page")
        if type(page) is not int or page < 1 or (previous is not None and page != previous + 1):
            raise ValueError(f"Invalid page sequence in manifest: {page!r} after {previous!r}.")

        file = f"raw/stations_page_{page}.json"
        if entry.get("file") != file:
            raise ValueError(f"Page {page}: expected file {file} in manifest.")
        body = (run_dir / file).read_bytes()
        if hashlib.sha256(body).hexdigest() != entry.get("sha256"):
            raise ValueError(f"Page {page}: SHA-256 mismatch.")

        actual_page, source_total, ids = read_metadata(body)
        if actual_page != page:
            raise ValueError(f"Page {page}: JSON reports page {actual_page}.")
        for field, actual in (
            ("size_bytes", len(body)),
            ("record_count", len(ids)),
            ("source_total", source_total),
        ):
            declared = entry.get(field)
            if type(declared) is not int or declared != actual:
                raise ValueError(f"Page {page}: {field} does not match the raw file.")

        page_ids = set(ids)
        if len(page_ids) != len(ids) or not page_ids.isdisjoint(seen_ids):
            raise ValueError(f"Page {page}: duplicate station IDs in the run.")
        seen_ids.update(page_ids)
        previous = page

    return requested_count, len(seen_ids)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_dir", type=Path, help="Directory containing manifest.json and raw/.")
    args = parser.parse_args()

    try:
        pages, records = validate_run(args.run_dir)
    except (ValueError, OSError) as exc:
        parser.exit(1, f"G1 failed: {exc}\n")

    print(f"G1 passed: {pages} pages, {records} station records.")


if __name__ == "__main__":
    main()
