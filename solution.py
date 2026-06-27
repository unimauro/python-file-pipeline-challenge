"""Tax Form Generation Pipeline — reference solution.

Reads data/transactions.csv -> cleans -> aggregates per account ->
writes one form_<id>.xml per account + summary.parquet + summary.pdf.

Design notes (why it scales to 100M+ rows):
  * The CSV is read row-by-row through a **generator** (`stream_rows`), so memory
    stays O(number of accounts), not O(number of transactions).
  * Money uses **Decimal**, never float, to avoid binary rounding on currency.
  * Dirty/malformed rows are skipped (and counted), never crash the run.
  * For true production scale you'd swap the CSV source for partitioned Parquet
    read with pyarrow datasets and shard the per-account writes across workers.

Run:  python solution.py
"""

from __future__ import annotations

import csv
from collections import defaultdict
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Iterator

import pyarrow as pa
import pyarrow.parquet as pq
from lxml import etree

HERE = Path(__file__).parent
DATA = HERE / "data" / "transactions.csv"
OUT = HERE / "out"

VALID_TYPES = {"DIVIDEND", "INTEREST", "SALE", "FEE"}
INCOME_TYPES = {"DIVIDEND", "INTEREST", "SALE"}
ZERO = Decimal("0.00")


def to_money(raw: str | None) -> Decimal:
    """Parse a money string into Decimal; blanks/garbage become 0.00."""
    if not raw or not raw.strip():
        return ZERO
    try:
        return Decimal(raw.strip()).quantize(Decimal("0.01"))
    except InvalidOperation:
        return ZERO


def stream_rows(path: Path) -> Iterator[dict]:
    """Yield valid transaction rows one at a time. Skips malformed rows.

    A row is malformed when it has no account_id or an unknown tx_type
    (this is what filters out the garbage line in the sample data).
    """
    skipped = 0
    with path.open(newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            account_id = (row.get("account_id") or "").strip()
            tx_type = (row.get("tx_type") or "").strip().upper()
            if not account_id or tx_type not in VALID_TYPES:
                skipped += 1
                continue
            yield row
    if skipped:
        print(f"[clean] skipped {skipped} malformed/invalid row(s)")


@dataclass
class Account:
    account_id: str
    client_name: str = ""
    gross_income: Decimal = field(default_factory=lambda: ZERO)
    total_fees: Decimal = field(default_factory=lambda: ZERO)
    total_withheld: Decimal = field(default_factory=lambda: ZERO)

    @property
    def net_income(self) -> Decimal:
        return self.gross_income - self.total_fees


def aggregate(rows: Iterator[dict]) -> list[Account]:
    """Fold the streamed rows into one Account per account_id."""
    accounts: dict[str, Account] = defaultdict(lambda: Account(""))
    for row in rows:
        aid = row["account_id"].strip()
        acc = accounts[aid]
        acc.account_id = aid
        # keep the first non-empty client name we see for the account
        if not acc.client_name and (row.get("client_name") or "").strip():
            acc.client_name = row["client_name"].strip()

        tx_type = row["tx_type"].strip().upper()
        amount = to_money(row.get("amount"))
        acc.total_withheld += to_money(row.get("tax_withheld"))
        if tx_type == "FEE":
            acc.total_fees += amount
        elif tx_type in INCOME_TYPES:
            acc.gross_income += amount
    return sorted(accounts.values(), key=lambda a: a.account_id)


def write_xml_forms(accounts: list[Account], out_dir: Path) -> None:
    for acc in accounts:
        root = etree.Element(
            "Form1099", accountId=acc.account_id, clientName=acc.client_name
        )
        for tag, value in (
            ("GrossIncome", acc.gross_income),
            ("TotalFees", acc.total_fees),
            ("NetIncome", acc.net_income),
            ("TotalWithheld", acc.total_withheld),
        ):
            etree.SubElement(root, tag).text = str(value)
        tree = etree.ElementTree(root)
        tree.write(
            str(out_dir / f"form_{acc.account_id}.xml"),
            pretty_print=True,
            xml_declaration=True,
            encoding="UTF-8",
        )


def write_parquet_summary(accounts: list[Account], out_dir: Path) -> None:
    # Decimals -> float only at the boundary, for the columnar summary.
    table = pa.table(
        {
            "account_id": [a.account_id for a in accounts],
            "client_name": [a.client_name for a in accounts],
            "gross_income": [float(a.gross_income) for a in accounts],
            "total_fees": [float(a.total_fees) for a in accounts],
            "net_income": [float(a.net_income) for a in accounts],
            "total_withheld": [float(a.total_withheld) for a in accounts],
        }
    )
    pq.write_table(table, out_dir / "summary.parquet")


def write_pdf_summary(accounts: list[Account], out_dir: Path) -> None:
    """Bonus: a one-page PDF table. Skips silently if reportlab is absent."""
    try:
        from reportlab.lib import colors
        from reportlab.lib.pagesizes import A4
        from reportlab.platypus import SimpleDocTemplate, Table, TableStyle
    except ImportError:
        print("[pdf] reportlab not installed — skipping PDF")
        return

    header = ["Account", "Client", "Gross", "Fees", "Net", "Withheld"]
    data = [header] + [
        [
            a.account_id,
            a.client_name or "—",
            str(a.gross_income),
            str(a.total_fees),
            str(a.net_income),
            str(a.total_withheld),
        ]
        for a in accounts
    ]
    doc = SimpleDocTemplate(str(out_dir / "summary.pdf"), pagesize=A4)
    table = Table(data, repeatRows=1)
    table.setStyle(
        TableStyle(
            [
                ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#1f2937")),
                ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
                ("FONTSIZE", (0, 0), (-1, -1), 9),
                ("GRID", (0, 0), (-1, -1), 0.5, colors.grey),
                ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#f3f4f6")]),
                ("ALIGN", (2, 0), (-1, -1), "RIGHT"),
            ]
        )
    )
    doc.build([table])


def main() -> None:
    OUT.mkdir(exist_ok=True)
    accounts = aggregate(stream_rows(DATA))
    write_xml_forms(accounts, OUT)
    write_parquet_summary(accounts, OUT)
    write_pdf_summary(accounts, OUT)

    print(f"\nProcessed {len(accounts)} account(s) -> {OUT}/")
    for a in accounts:
        print(
            f"  {a.account_id} {a.client_name or '—':18} "
            f"gross={a.gross_income} fees={a.total_fees} "
            f"net={a.net_income} withheld={a.total_withheld}"
        )


if __name__ == "__main__":
    main()
