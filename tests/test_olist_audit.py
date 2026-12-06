import csv
from decimal import Decimal

import duckdb

from marketplace.delivery import OLIST, SOURCES, csv_bytes
from marketplace.olist_audit import blocked_rows, profile_sources, stage_audit, write_export


def test_audit_preserves_missing_sides_and_does_not_multiply_child_rows(tmp_path):
    date = "2018-08-01 10:00:00"
    sources = {
        "orders": [(key, "delivered", date) for key in ("split", "missing", "zero", "small")],
        "items": [
            ("split", 1, "12", "3"), ("split", 2, "4", "1"), ("missing", 1, "11", "2"),
            ("zero", 1, "10", "0"), ("small", 1, "19.99", "0"),
        ],
        "payments": [
            ("split", 1, "credit_card", 1, "25"), ("split", 1, "voucher", 1, "5"),
            ("zero", 1, "credit_card", 1, "0"), ("small", 1, "credit_card", 1, "10"),
        ],
    }
    for source, filename in OLIST.items():
        (tmp_path / filename).write_bytes(csv_bytes(SOURCES[source], sources[source]))
    with duckdb.connect() as conn:
        stage_audit(conn, tmp_path)
        profiles = profile_sources(conn)
        rows = {row["order_id"]: row for row in blocked_rows(conn)}
    assert profiles["duplicate_key_groups"] == {"orders": 0, "items": 0, "payments": 1}
    assert set(rows) == {"split", "missing", "zero"}
    assert rows["split"]["item_price_total_brl"] == Decimal("16.00")
    assert rows["split"]["freight_total_brl"] == Decimal("4.00")
    assert rows["split"]["payment_total_brl"] == Decimal("30.00")
    assert rows["split"]["item_rows"] == rows["split"]["payment_rows"] == 2
    assert rows["split"]["triggered_rules"] == "RECONCILIATION_BLOCK|PAYMENT_KEY"
    assert rows["zero"]["payment_total_brl"] == Decimal("0.00")
    assert rows["zero"]["signed_difference_brl"] == Decimal("-10.00")
    assert rows["missing"]["payment_rows"] == 0
    assert rows["missing"]["payment_total_brl"] is None
    assert rows["missing"]["signed_difference_brl"] is None
    assert rows["missing"]["absolute_difference_brl"] is None
    output = tmp_path / "audit.csv"
    write_export(output, list(rows.values()))
    with output.open(encoding="utf-8-sig", newline="") as handle:
        csv_rows = {row["order_id"]: row for row in csv.DictReader(handle)}
    assert csv_rows["missing"]["payment_total_brl"] == ""
    assert csv_rows["zero"]["payment_total_brl"] == "0.00"
