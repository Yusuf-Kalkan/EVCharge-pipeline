"""Extract and validate monthly charging energy from an EPDK report PDF."""

import argparse
import csv
import hashlib
import io
import json
import re
import unicodedata
from datetime import date
from decimal import Decimal
from pathlib import Path

from extract_stations import write_atomic
from load_epdk_monthly import FIELDS, load_monthly

MONTHS = "ocak subat mart nisan mayis haziran temmuz agustos eylul ekim kasim aralik".split()
PROVINCES = (
    "Adana,Adıyaman,Afyonkarahisar,Ağrı,Amasya,Ankara,Antalya,Artvin,Aydın,Balıkesir,"
    "Bilecik,Bingöl,Bitlis,Bolu,Burdur,Bursa,Çanakkale,Çankırı,Çorum,Denizli,"
    "Diyarbakır,Edirne,Elazığ,Erzincan,Erzurum,Eskişehir,Gaziantep,Giresun,Gümüşhane,Hakkâri,"
    "Hatay,Isparta,Mersin,İstanbul,İzmir,Kars,Kastamonu,Kayseri,Kırklareli,Kırşehir,"
    "Kocaeli,Konya,Kütahya,Malatya,Manisa,Kahramanmaraş,Mardin,Muğla,Muş,Nevşehir,"
    "Niğde,Ordu,Rize,Sakarya,Samsun,Siirt,Sinop,Sivas,Tekirdağ,Tokat,"
    "Trabzon,Tunceli,Şanlıurfa,Uşak,Van,Yozgat,Zonguldak,Aksaray,Bayburt,Karaman,"
    "Kırıkkale,Batman,Şırnak,Bartın,Ardahan,Iğdır,Yalova,Karabük,Kilis,Osmaniye,Düzce"
).split(",")
NUMBER = re.compile(r"(?<![\w.,])(?:\d{1,3}(?:\.\d{3})+|\d+)(?:,\d+)?(?![\w.,%])")
PERCENT = re.compile(r"(\d{1,3}(?:,\d+)?)\s*%")
COL = re.compile(r"\S(?:.*?\S)?(?=\s{2,}|$)")


def fold(text: str) -> str:
    text = unicodedata.normalize("NFKD", text.casefold()).replace("ı", "i")
    return " ".join("".join(c for c in text if not unicodedata.combining(c)).split())


PROVINCE_CODES = {fold(name): (f"TR-{i:02d}", name) for i, name in enumerate(PROVINCES, 1)}


def amount(text: str) -> Decimal:
    return Decimal(text.replace(".", "").replace(",", "."))


def shares_agree(values: list[Decimal], shares: list[Decimal], total: Decimal) -> bool:
    return total > 0 and all(
        abs(value * 100 / total - share) <= Decimal("0.02")
        for value, share in zip(values, shares, strict=True)
    )


def unique_page(pages: list[str], title: str) -> tuple[int, str]:
    matches = [(n, page) for n, page in enumerate(pages, start=1) if title in fold(page)]
    if len(matches) != 1:
        raise ValueError(f"Expected one page matching {title!r}; found {len(matches)}.")
    return matches[0]


def national_energy(page: str) -> Decimal:
    lines = page.splitlines()
    label = next((i for i, line in enumerate(lines) if "yesil sarj istasyonlari disi" in fold(line)), None)
    if label is None:
        raise ValueError("Could not find the green and other national consumption categories.")
    numbers = [line for line in lines[label + 1:] if line.strip()][:2]
    if len(numbers) != 2:
        raise ValueError("National consumption values or shares are missing.")
    values = [amount(value) for value in NUMBER.findall(numbers[0])]
    shares = [amount(share) for share in PERCENT.findall(numbers[1])]
    total = sum(values, Decimal(0))
    if len(values) != 2 or len(shares) != 2 or not shares_agree(values, shares, total):
        raise ValueError("National values and reported shares do not reconcile.")
    return total


def province_energy(page: str, total: Decimal) -> list[tuple[str, str, Decimal]]:
    lines = page.splitlines()
    header = next((i for i, line in enumerate(lines) if "ilk on il" in fold(line) or "ilk 10 il" in fold(line)), None)
    shares_line = next((i for i, line in enumerate(lines) if len(PERCENT.findall(line)) == 10), None)
    if header is None or shares_line is None or shares_line <= header:
        raise ValueError("Missing top-ten province labels or percentage row.")
    for line in lines[shares_line + 1:]:
        labels = list(COL.finditer(line))
        codes = [PROVINCE_CODES.get(fold(m.group())) for m in labels]
        if len(codes) == 10 and all(codes):
            break
    else:
        raise ValueError("Could not identify ten distinct province labels.")
    if len(set(codes)) != 10:
        raise ValueError("Duplicate province labels in the chart.")

    centers = [(m.start() + m.end()) / 2 for m in labels]
    boundaries = [
        centers[0] - (centers[1] - centers[0]) / 2,
        *((a + b) / 2 for a, b in zip(centers, centers[1:])),
        centers[-1] + (centers[-1] - centers[-2]) / 2,
    ]
    tokens = [
        ((m.start() + m.end()) / 2, amount(m.group()))
        for line in lines[header + 1:shares_line]
        for m in NUMBER.finditer(line)
    ]
    values = []
    for left, right in zip(boundaries, boundaries[1:]):
        matches = [value for position, value in tokens if left <= position < right]
        if len(matches) != 1:
            raise ValueError("A province column has an ambiguous consumption value.")
        values.append(matches[0])
    shares = [amount(share) for share in PERCENT.findall(lines[shares_line])]
    if not shares_agree(values, shares, total) or sum(values) > total:
        raise ValueError("Province values do not reconcile with the published shares and national total.")
    return [(code, name, value) for (code, name), value in zip(codes, values, strict=True)]


def parse_report(pages: list[str]) -> tuple[date, list[tuple[str, str, Decimal]], dict[str, int]]:
    if not pages:
        raise ValueError("The report has no pages.")
    cover = fold(pages[0])
    months = "|".join(MONTHS)
    periods = re.findall(rf"\b({months})\s+(\d{{4}})\b", cover)
    if "sarj hizmeti piyasasi aylik istatistikleri" not in cover or len(periods) != 1:
        raise ValueError("Could not identify the EPDK report and reporting month on the cover.")
    month_name, year = periods[0]
    month = date(int(year), MONTHS.index(month_name) + 1, 1)
    label = f"{month_name} {year}"
    national_page, national = unique_page(pages, f"{label} toplam elektrik tuketimi (mwh)")
    provincial_page, provincial = unique_page(
        pages, f"sarj istasyonlarindaki elektrik tuketimi (mwh) ve paylari ({label})",
    )
    total = national_energy(national)
    return month, [("TR", "Türkiye", total), *province_energy(provincial, total)], {
        "national": national_page, "provinces": provincial_page,
    }


def extract(
    pdf: Path, output: Path, report_url: str, expected_month: date | None = None,
) -> tuple[date, int]:
    from pypdf import PdfReader

    if not report_url.startswith("https://"):
        raise ValueError("The source report URL must use HTTPS.")
    if output.suffix.lower() != ".csv" or output.resolve() == pdf.resolve():
        raise ValueError("Write the parsed report to a separate .csv file.")
    raw = pdf.read_bytes()
    reader = PdfReader(io.BytesIO(raw))
    pages = [page.extract_text(extraction_mode="layout") for page in reader.pages]
    month, observations, page_numbers = parse_report(pages)
    if expected_month is not None and month != expected_month:
        raise ValueError(f"Expected the {expected_month:%Y-%m} report, found {month:%Y-%m}.")
    buffer = io.StringIO(newline="")
    writer = csv.writer(buffer)
    writer.writerow(FIELDS)
    for code, name, value in observations:
        writer.writerow((month.isoformat(), code, name, value, report_url, report_url))
    write_atomic(output, buffer.getvalue().encode("utf-8"))
    manifest = {
        "month": month.isoformat(), "report_url": report_url,
        "pdf_sha256": hashlib.sha256(raw).hexdigest(),
        "pdf_pages": page_numbers, "rows": len(observations),
    }
    write_atomic(output.with_suffix(".manifest.json"), (json.dumps(manifest, indent=2) + "\n").encode())
    return month, len(observations)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("pdf", type=Path)
    parser.add_argument("--report-url", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--db", type=Path, help="Also load the validated CSV into DuckDB.")
    args = parser.parse_args()
    try:
        from pypdf.errors import PdfReadError
        import duckdb
    except ImportError:
        parser.exit(1, "Install project requirements before extracting a report.\n")
    try:
        month, count = extract(args.pdf, args.output, args.report_url)
        if args.db is not None:
            load_monthly(args.db, args.output)
    except (OSError, ValueError, PdfReadError, duckdb.Error) as exc:
        parser.exit(1, f"EPDK PDF extraction failed: {exc}\n")
    print(f"Extracted {count} observations for {month:%Y-%m}.")


if __name__ == "__main__":
    main()
