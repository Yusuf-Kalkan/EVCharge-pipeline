"""Find, archive, validate, and load an EPDK monthly charging report."""

import argparse
import hashlib
import re
from datetime import date
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urljoin, urlsplit

from extract_epdk_pdf import MONTHS, extract, fold
from extract_stations import write_atomic
from load_epdk_monthly import load_monthly

CATALOGUE_URL = (
    "https://www.epdk.gov.tr/Detay/Icerik/3-0-222-1040/"
    "enerji-donusumusarj-hizmeti-piyasasi--istatistik"
)
PERIOD = re.compile(r"\b(" + "|".join(MONTHS) + r")\s*(\d{4})\b")
OFFICIAL_HOSTS = {"www.epdk.gov.tr", "epdk.gov.tr"}


class ReportCatalogue(HTMLParser):
    def __init__(self):
        super().__init__()
        self.reports: dict[date, str] = {}

    def handle_starttag(self, tag, attrs):
        if tag != "a":
            return
        attrs = dict(attrs)
        title = fold(attrs.get("title") or "")
        if "sarj hizmeti piyasasi aylik istatistikleri" not in title:
            return
        period = PERIOD.search(title)
        url = urljoin(CATALOGUE_URL, attrs.get("href") or "")
        address = urlsplit(url)
        if (
            period is None or address.scheme != "https" or address.netloc not in OFFICIAL_HOSTS
            or address.path.lower() != "/detay/downloaddocument"
            or not address.query.startswith("id=")
        ):
            return
        month = date(int(period[2]), MONTHS.index(period[1]) + 1, 1)
        previous = self.reports.get(month)
        if previous is not None and previous != url:
            raise ValueError(f"Conflicting official links for {month:%Y-%m}.")
        self.reports[month] = url


def official_content(session, url: str) -> bytes:
    response = session.get(url, timeout=(10, 30))
    response.raise_for_status()
    final = urlsplit(response.url)
    if final.scheme != "https" or final.netloc not in OFFICIAL_HOSTS:
        raise ValueError("The EPDK request redirected outside the official domain.")
    return response.content


def refresh(
    session, db: Path, archive: Path, month: date | None = None,
    *, catalogue_file: Path | None = None, local_pdf: Path | None = None,
) -> tuple[date, int, str]:
    parser = ReportCatalogue()
    if catalogue_file:
        html = catalogue_file.read_text(encoding="utf-8-sig")
    else:
        html = official_content(session, CATALOGUE_URL).decode("utf-8-sig")
    parser.feed(html)
    if not parser.reports:
        raise ValueError("The EPDK catalogue contains no recognizable monthly report links.")
    month = month or max(parser.reports)
    if month not in parser.reports:
        raise ValueError(f"The EPDK catalogue has no report for {month:%Y-%m}.")
    url = parser.reports[month]

    period_dir = archive / month.strftime("%Y-%m")
    url_key = hashlib.sha256(url.encode()).hexdigest()
    receipt = period_dir / f"source-{url_key}.txt"
    if local_pdf is not None:
        raw, origin = local_pdf.read_bytes(), "local PDF"
    elif receipt.is_file():
        digest = receipt.read_text(encoding="ascii").strip()
        if not re.fullmatch(r"[a-f0-9]{64}", digest):
            raise ValueError("Invalid EPDK archive receipt.")
        raw = (period_dir / digest / "report.pdf").read_bytes()
        if hashlib.sha256(raw).hexdigest() != digest:
            raise ValueError("The cached EPDK PDF does not match its checksum.")
        origin = "archive"
    else:
        raw, origin = official_content(session, url), "EPDK download"

    if not raw.startswith(b"%PDF-"):
        raise ValueError("The source returned a file without a PDF header.")
    digest = hashlib.sha256(raw).hexdigest()
    run_dir = period_dir / digest
    pdf = run_dir / "report.pdf"
    if not pdf.is_file():
        write_atomic(pdf, raw)
    elif hashlib.sha256(pdf.read_bytes()).hexdigest() != digest:
        raise ValueError("The content-addressed EPDK archive has been modified.")
    extracted = run_dir / "energy.csv"
    _, count = extract(pdf, extracted, url, expected_month=month)
    write_atomic(receipt, (digest + "\n").encode("ascii"))
    load_monthly(db, extracted)
    return month, count, origin


def report_month(value: str) -> date:
    if not re.fullmatch(r"\d{4}-\d{2}", value):
        raise argparse.ArgumentTypeError("Use YYYY-MM.")
    try:
        return date.fromisoformat(value + "-01")
    except ValueError as exc:
        raise argparse.ArgumentTypeError("Use a valid reporting month.") from exc


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--month", type=report_month, help="YYYY-MM. The latest listed report is the default.")
    parser.add_argument("--catalogue-file", type=Path, help="Use an archived catalogue HTML file.")
    parser.add_argument("--pdf", type=Path, help="Use an already downloaded official report.")
    args = parser.parse_args()
    try:
        import duckdb
        import requests
        from pypdf.errors import PdfReadError
    except ImportError:
        parser.exit(1, "Install project requirements before refreshing EPDK data.\n")
    try:
        with requests.Session() as session:
            month, count, origin = refresh(
                session, args.db, args.archive, args.month,
                catalogue_file=args.catalogue_file, local_pdf=args.pdf,
            )
    except (OSError, ValueError, PdfReadError, duckdb.Error, requests.RequestException) as exc:
        parser.exit(1, f"EPDK refresh failed: {exc}\n")
    print(f"EPDK {month:%Y-%m}: {count} observations loaded ({origin}).")


if __name__ == "__main__":
    main()
