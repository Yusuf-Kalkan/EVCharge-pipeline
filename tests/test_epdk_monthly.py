import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import duckdb

from demo import invoke

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "outputs"))

from extract_epdk_pdf import parse_report
from refresh_epdk_monthly import ReportCatalogue, refresh


class EpdkMonthlyTest(unittest.TestCase):
    def test_official_catalogue_periods_and_non_pdf_response(self):
        html = (
            '<a href="/Detay/DownloadDocument?id=one" title="Şarj Hizmeti Piyasası Aylık İstatistikleri-Nisan2026 ">PDF</a>'
            '<a href="/Detay/DownloadDocument?id=two" title="Şarj Hizmeti Piyasası Aylık İstatistikleri-Ekim 2026">PDF</a>'
            '<a href="https://example.org/Detay/DownloadDocument?id=bad" title="Şarj Hizmeti Piyasası Aylık İstatistikleri-Kasım 2026">PDF</a>'
        )
        catalogue = ReportCatalogue()
        catalogue.feed(html)
        self.assertEqual([str(month) for month in sorted(catalogue.reports)], ["2026-04-01", "2026-10-01"])
        self.assertTrue(catalogue.reports[max(catalogue.reports)].endswith("id=two"))

        temporary = self.enterContext(tempfile.TemporaryDirectory())
        root = Path(temporary)
        page = root / "index.html"
        page.write_text(html, encoding="utf-8")
        wrong = root / "download.pdf"
        wrong.write_bytes(b"<html>Download failed</html>")
        db = root / "energy.duckdb"
        with self.assertRaisesRegex(ValueError, "PDF header"):
            refresh(None, db, root / "archive", catalogue_file=page, local_pdf=wrong)
        self.assertFalse(db.exists())

    def test_pdf_chart_alignment_and_share_validation(self):
        provinces = ["İSTANBUL", "ANKARA", "İZMİR", "BURSA", "ANTALYA", "KOCAELİ",
                     "BALIKESİR", "BOLU", "KONYA", "KAYSERİ"]
        values = ["1.000", "900", "800", "700", "600", "500", "400", "300", "200", "100"]
        shares = [f"{n},00%" for n in range(10, 0, -1)]
        chart = "\n".join([
            "Şarj İstasyonlarındaki Elektrik Tüketimi (MWh) ve Payları (Ekim 2026)",
            "(İlk On İl)",
            *("".join(f"{value:^{18}}" for value in row) for row in (values, shares, provinces)),
        ])
        pages = [
            "ŞARJ HİZMETİ PİYASASI AYLIK İSTATİSTİKLERİ\nEkim 2026",
            "Ekim 2026 Toplam Elektrik Tüketimi (MWh)\n"
            "Yeşil Şarj İstasyonları*     Yeşil Şarj İstasyonları Dışı\n"
            "6.000     4.000\n60,00%     40,00%",
            chart,
        ]
        month, rows, page_numbers = parse_report(pages)
        self.assertEqual(str(month), "2026-10-01")
        self.assertEqual(page_numbers, {"national": 2, "provinces": 3})
        self.assertEqual(rows[0], ("TR", "Türkiye", 10000))
        self.assertEqual(rows[5], ("TR-07", "Antalya", 600))
        self.assertEqual(len(rows), 11)
        pages[2] = chart.replace("10,00%", "11,00%", 1)
        with self.assertRaisesRegex(ValueError, "published shares"):
            parse_report(pages)

    def test_curated_totals_repeated_load_and_missing_previous_month(self):
        temporary = self.enterContext(tempfile.TemporaryDirectory())
        db = Path(temporary) / "energy.duckdb"
        for _ in range(2):
            invoke("load_epdk_monthly.py", "--db", db)
        with duckdb.connect(str(db), read_only=True) as connection:
            totals = connection.execute("""
                SELECT COUNT(*), SUM(energy_mwh) FROM fact_epdk_monthly_energy
                WHERE geography_code = 'TR'
            """).fetchone()
            self.assertEqual(totals, (10, 747468))
            rows = connection.execute("""
                SELECT energy_mwh, monthly_change_pct FROM mart_epdk_monthly_energy
                WHERE geography_code = 'TR-07' ORDER BY month
            """).fetchall()
            self.assertEqual(rows, [(4552, None), (3699, -18.74), (3341, -9.68)])

        invalid = Path(temporary) / "invalid.csv"
        invalid.write_text(
            "month,geography_code,geography_name,energy_mwh,report_url,transcription_url\n"
            "2026-10-01,TR-07,Antalya,999999,https://example.org/report,https://example.org/source\n",
            encoding="utf-8",
        )
        with self.assertRaises(subprocess.CalledProcessError):
            invoke("load_epdk_monthly.py", "--db", db, "--input", invalid, capture_output=True)
        with duckdb.connect(str(db), read_only=True) as connection:
            self.assertEqual(connection.execute("""
                SELECT energy_mwh FROM fact_epdk_monthly_energy
                WHERE month = '2026-10-01' AND geography_code = 'TR-07'
            """).fetchone(), (3341,))
