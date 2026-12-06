"""Deterministic, fictional BRL transactions and feature demos."""
from datetime import date, datetime, time, timedelta, timezone

from .delivery import SOURCES, write_delivery
from .pipeline import revise_report, run_pipeline
from .store import Store

FIRST_DAY = date(2025, 1, 1)
CLOCK = datetime(2025, 1, 20, 12, tzinfo=timezone.utc)


def clean_rows(day):
    a, b = f"{day}-a", f"{day}-b"
    return {
        "orders": [(a, "delivered", f"{day} 10:00:00"), (b, "canceled", f"{day} 11:30:00")],
        "items": [(a, 1, "40.00", "5.00"), (a, 2, "65.00", "10.00"), (b, 1, "30.00", "0.00")],
        "payments": [(a, 1, "credit_card", 2, "100.00"), (a, 2, "voucher", 1, "20.00"),
                     (b, 1, "debit_card", 1, "30.00")],
    }


def fixture(root, day=FIRST_DAY, version=1, *, fault=None, payments_only=False, late=False):
    data = clean_rows(day)
    pay = data["payments"]
    first = pay[0]
    if fault == "duplicate":
        pay.append(first)
    elif fault == "orphan":
        pay.append(("unknown-order", 1, "boleto", 1, "3.00"))
    elif fault == "missing_id":
        pay[0] = ("", *first[1:])
    elif fault == "malformed":
        pay[0] = (*first[:-1], "one hundred")
    elif fault == "bad_type":
        pay[0] = (*first[:2], "cheque", *first[3:])
    elif fault == "negative":
        pay[0] = (*first[:-1], "-1.00")
    elif fault == "material":
        pay[0] = (*first[:-1], "111.00")
    elif fault == "correction":
        pay[0] = (*first[:-1], "105.00")
    elif fault == "empty":
        data = {source: [] for source in data}
    elif fault not in {None, "renamed"}:
        raise ValueError(f"Unknown fixture case: {fault}")
    if payments_only:
        data = {"payments": data["payments"]}
    files = {source: (SOURCES[source], rows) for source, rows in data.items()}
    if fault == "renamed":
        files["payments"] = ((*SOURCES["payments"][:-1], "amount"), pay)
    arrival = datetime.combine(day + timedelta(days=1), time(13 if late else 8), timezone.utc)
    return write_delivery(root, day, version, arrival, "synthetic", files)


def totals(workspace):
    with Store(workspace).open(read_only=True) as conn:
        return conn.execute("""
            select coalesce(sum(order_count), 0), coalesce(sum(payments_kpi_brl), 0),
                   coalesce(sum(expected_brl), 0), coalesce(sum(unexplained_brl), 0)
            from published_daily
        """).fetchone()


def demo(workspace):
    store = Store(workspace)
    if store.db.exists():
        raise ValueError("Use a new workspace for the deterministic demo")
    inbox = store.path / "inbox"
    clean = fixture(inbox)
    bad = fixture(inbox, version=2, fault="duplicate", payments_only=True)
    correction = fixture(inbox, version=3, fault="correction", payments_only=True, late=True)

    def replay(label, delivery, expected, expected_kpi):
        result = run_pipeline(workspace, [delivery], as_of=CLOCK)
        orders, kpi, expected_amount, unexplained = totals(workspace)
        print(f"{label}: {result.status} | orders={orders} KPI=BRL {kpi:.2f} "
              f"expected=BRL {expected_amount:.2f} unexplained=BRL {unexplained:.2f} "
              f"| rules={', '.join(result.rules) or 'none'}")
        if result.status != expected or kpi != expected_kpi:
            raise RuntimeError(result.detail or f"Unexpected result: {result}")
        return result

    first = replay("Clean release", clean, "published", 150)
    replay("Rejected duplicate delivery", bad, "rejected", 150)
    with store.open(read_only=True) as conn:
        issue_id, rule, owner, state = conn.execute("""
            select issue_id, rule_id, owner, status from issues where rule_id='PAYMENT_KEY'
        """).fetchone()
    print(f"Issue {issue_id[:8]}: {state} to {owner} | {rule} protects daily_payments")
    fixed = replay("Corrected delivery replay", correction, "published", 155)
    with store.open(read_only=True) as conn:
        evidence = conn.execute("select status, resolution_run_id from issues where issue_id=?",
                                [issue_id]).fetchone()
    if evidence != ("resolved", fixed.run_id):
        raise RuntimeError(f"Missing corrective evidence: {evidence}")
    print(f"Resolution: {evidence[0]} by run {fixed.run_id[:8]}")
    replay("Identical rerun", correction, "no_change", 155)
    replay("Older delivery replay", clean, "stale", 155)
    change = revise_report(workspace, actor="Finance Analytics", reason="Exclude canceled and unavailable orders",
                           version="v2", as_of=CLOCK)
    if totals(workspace)[1] != 125:
        raise RuntimeError("Unexpected v2 KPI")
    print(f"KPI definition release {change.release_id[:8]}: BRL 155.00 (v1) -> BRL 125.00 (v2)")
    print(f"Workspace: {store.path}\nFirst release: {first.release_id}\nCorrection release: {fixed.release_id}")
