"""Reproduce the Olist gate in a fresh workspace and audit the original CSV rows."""
import argparse
import csv
import json
from collections import defaultdict
from pathlib import Path
from tempfile import mkdtemp

import duckdb

from .candidate import sql_path
from .delivery import OLIST, delivery_paths, prepare_olist, utc
from .governance import records
from .pipeline import run_pipeline
from .store import ROOT

AS_OF = "2018-10-20T12:00:00Z"
AUDIT_SQL = ROOT / "reports" / "olist_reconciliation_audit.sql"
AUDIT_CSV = ROOT / "reports" / "olist_reconciliation_audit.csv"
GATE = "RECONCILIATION_BLOCK"
SOURCE_COLUMNS = {
    "orders": ("order_id", "order_status", "order_purchase_timestamp", "order_delivered_customer_date"),
    "items": ("order_id", "order_item_id", "price", "freight_value"),
    "payments": ("order_id", "payment_sequential", "payment_type", "payment_installments", "payment_value"),
}
COLUMNS = {
    "orders": "trim(order_id) order_id, cast(order_purchase_timestamp as date) event_date, trim(order_status) order_status",
    "items": ("trim(order_id) order_id, cast(order_item_id as integer) order_item_id, "
              "cast(price as decimal(18,2)) price, cast(freight_value as decimal(18,2)) freight_value"),
    "payments": ("trim(order_id) order_id, cast(payment_sequential as integer) payment_sequential, "
                 "cast(payment_value as decimal(18,2)) payment_value"),
}
GROUPS = ("payments_above_expected", "payments_below_expected", "missing_payments",
          "missing_items", "missing_both")


def equal(actual, expected, label):
    if actual != expected:
        raise RuntimeError(f"{label}: expected {expected!r}, observed {actual!r}")


def stage_audit(conn, snapshot):
    for source, filename in OLIST.items():
        conn.execute(f"""
            create temp table source_{source} as select {COLUMNS[source]}
            from read_csv(?, delim=',', header=true, all_varchar=true)
        """, [str(snapshot / filename)])
    conn.execute(AUDIT_SQL.read_text(encoding="utf-8"))


def blocked_rows(conn):
    return records(conn, "select * from audit_blocked_orders order by event_date, order_id")


def profile_sources(conn):
    order, items, payments = conn.execute("""
        select (select count(*) from source_orders),
               (select count(*) from source_items),
               (select count(*) from source_payments)
    """).fetchone()
    key_columns = {"orders": "order_id", "items": "order_id, order_item_id",
                   "payments": "order_id, payment_sequential"}
    duplicate_keys = {}
    orphan_rows = {}
    for dataset, columns in key_columns.items():
        duplicate_keys[dataset] = conn.execute(f"""
            select count(*) from (
                select {columns} from source_{dataset} group by {columns} having count(*) > 1
            )
        """).fetchone()[0]
        if dataset != "orders":
            orphan_rows[dataset] = conn.execute(f"""
                select count(*) from source_{dataset} anti join source_orders using (order_id)
            """).fetchone()[0]
    if duplicate_keys["orders"]:
        raise RuntimeError("The CSV contains duplicate order IDs. Resolve the parent grain before tracing order totals.")
    equal(conn.execute("select count(*) from audit_order_totals").fetchone()[0], order, "Audit order grain")
    # Check the child counts and monetary totals independently across the complete source files.
    raw = conn.execute("""
        select (select sum(price) from source_items), (select sum(freight_value) from source_items),
               (select sum(payment_value) from source_payments)
    """).fetchone()
    joined = conn.execute("""
        select sum(item_rows), sum(payment_rows), sum(item_price_total_brl),
               sum(freight_total_brl), sum(payment_total_brl) from audit_order_totals
    """).fetchone()
    equal(joined, (items, payments, *raw), "Source child counts and totals after joining")
    return {
        "rows": {"orders": order, "items": items, "payments": payments},
        "duplicate_key_groups": duplicate_keys, "orphan_rows": orphan_rows,
        "price_total_brl": raw[0], "freight_total_brl": raw[1], "payment_total_brl": raw[2],
    }


def inspect_run(conn, workspace, run_id, alias):
    db = workspace / "governance.duckdb"
    conn.execute(f"attach {sql_path(db)} as {alias} (read_only)")
    if run_id is None:
        row = conn.execute(f"""
            select r.run_id from {alias}.runs r
            where r.status='rejected' and exists (
                select 1 from {alias}.findings f where f.run_id=r.run_id and f.rule_id=?
            )
            order by r.finished_at desc limit 1
        """, [GATE]).fetchone()
        if row is None:
            raise RuntimeError(f"No previous reconciliation rejection in {workspace}")
        run_id = row[0]
    status, release_id, dates = conn.execute(f"""
        select status, release_id, len(build_dates) from {alias}.runs where run_id=?
    """, [run_id]).fetchone()
    equal((status, release_id), ("rejected", None), f"{alias} release outcome")
    artifacts = workspace / "runs" / run_id
    candidate = f"{alias}_candidate"
    conn.execute(f"attach {sql_path(artifacts / 'candidate.duckdb')} as {candidate} (read_only)")
    gate = conn.execute(f"""
        select order_id, event_date, item_rows, payment_rows, expected_brl, recorded_brl,
               difference_brl, reconciliation_status
        from {candidate}.order_reconciliation
        where reconciliation_status in ('missing_delivered_side', 'material_delivered')
        order by event_date, order_id
    """).fetchall()
    test_results = json.loads((artifacts / "target" / "test_results.json").read_text(encoding="utf-8"))
    tests = {test["unique_id"].rsplit(".", 1)[-1]: (test["status"], test["failures"])
             for test in test_results["results"]}
    equal(tests["reconciliation_block"], ("fail", len(gate)), f"{alias} dbt gate")
    findings = conn.execute(f"""
        select count(*), sum(failing_count) from {alias}.findings where run_id=? and rule_id=?
    """, [run_id, GATE]).fetchone()
    equal(findings, (len({row[1] for row in gate}), len(gate)), f"{alias} logged gate findings")
    inputs = conn.execute(f"""
        select event_date, dataset, sequence, checksum, row_count
        from {alias}.deliveries join {alias}.run_inputs using (delivery_id)
        where run_id=? order by event_date, dataset, sequence
    """, [run_id]).fetchall()
    summary = {"run_id": run_id, "built_dates": dates, "gate_rows": len(gate), "gate_dates": findings[0],
               "candidate_rows": conn.execute(f"select count(*) from {candidate}.order_reconciliation").fetchone()[0],
               "distinct_gate_orders": len({row[0] for row in gate}),
               "coalesced_absolute_brl": sum(abs(row[6]) for row in gate),
               "tests": tests, "input_files": len(inputs), "input_rows": sum(row[4] for row in inputs)}
    equal(summary["distinct_gate_orders"], summary["gate_rows"], f"{alias} gate order grain")
    return summary, gate, inputs


def compare_candidate(conn, gate):
    # Apply the production zero presentation only for the model comparison, never for the CSV.
    audit_amounts = """
        select order_id, event_date, order_status, item_rows, payment_rows,
               coalesce(expected_total_brl, 0) expected_brl,
               coalesce(payment_total_brl, 0) recorded_brl,
               coalesce(payment_total_brl, 0) - coalesce(expected_total_brl, 0) difference_brl
        from audit_order_totals
    """
    model_amounts = """
        select order_id, event_date, order_status, item_rows, payment_rows, expected_brl,
               recorded_brl, difference_brl
        from reproduced_candidate.order_reconciliation
    """
    differences = conn.execute(f"""
        select count(*) from (
            ({audit_amounts} except all {model_amounts})
            union all
            ({model_amounts} except all {audit_amounts})
        ) delta
    """).fetchone()[0]
    equal(differences, 0, "Full source-to-dbt comparison")
    audit_gate = conn.execute("""
        select order_id, event_date, item_rows, payment_rows, coalesce(expected_total_brl, 0),
               coalesce(payment_total_brl, 0),
               coalesce(payment_total_brl, 0) - coalesce(expected_total_brl, 0), gate_reason
        from audit_blocked_orders
        order by event_date, order_id
    """).fetchall()
    equal(audit_gate, gate, "Independently calculated gate population")


def trace_examples(snapshot, rows):
    groups = defaultdict(list)
    for row in rows:
        groups[row["investigation_classification"]].append(row)
    samples = {}
    for group in GROUPS:
        ordered = sorted(groups[group], key=lambda row: (row["absolute_difference_brl"] or 0, row["order_id"]))
        if not ordered:
            continue
        indices = sorted({0, len(ordered) // 2, len(ordered) - 1})
        for position, index in enumerate(indices, 1):
            order = ordered[index]
            samples[order["order_id"]] = {"case": f"{group}-{position}", "audit": order,
                                           "source_rows": {source: [] for source in OLIST}}
    for source, filename in OLIST.items():
        with (snapshot / filename).open(encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            for row in reader:
                key = row["order_id"].strip()
                if key in samples:
                    samples[key]["source_rows"][source].append({
                        "line": reader.line_num, **{column: row[column] for column in SOURCE_COLUMNS[source]}
                    })
    for sample in samples.values():
        for source, count_field in (("orders", "order_rows"), ("items", "item_rows"), ("payments", "payment_rows")):
            equal(len(sample["source_rows"][source]), sample["audit"][count_field], f"Original {source} sample rows")
    return list(samples.values())


def write_export(output, rows):
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def run_audit(source, workspace_root, previous_workspace=None):
    workspace_root.mkdir(parents=True, exist_ok=True)
    root = Path(mkdtemp(prefix="replay-", dir=workspace_root)).resolve()
    inbox, workspace = root / "inbox", root / "reproduction"
    prepared_dates = prepare_olist(source, inbox)
    result = run_pipeline(workspace, delivery_paths(inbox), as_of=utc(AS_OF))
    equal(result.status, "rejected", f"Expected a reconciliation rejection. Run {root}: {result.detail}")
    snapshot = inbox / "_snapshot"
    with duckdb.connect(config={"threads": 2}) as conn:
        stage_audit(conn, snapshot)
        inputs_profile = profile_sources(conn)
        reproduced, gate, inputs = inspect_run(conn, workspace, result.run_id, "reproduced")
        equal(reproduced["built_dates"], prepared_dates, "Prepared versus built dates")
        equal(reproduced["input_rows"], sum(inputs_profile["rows"].values()), "Archived versus original rows")
        equal(conn.execute("select count(*) from reproduced.releases").fetchone()[0], 0,
              "Isolated workspace release count")
        compare_candidate(conn, gate)
        previous = None
        if previous_workspace is not None:
            earlier, earlier_gate, earlier_inputs = inspect_run(conn, previous_workspace, None, "previous")
            new, old = set(gate), set(earlier_gate)
            previous = {
                **earlier, "exact_gate_match": new == old, "exact_delivery_match": inputs == earlier_inputs,
                "added_or_changed_gate_rows": sorted(new - old),
                "removed_or_changed_gate_rows": sorted(old - new),
                "delivery_metadata_differences": len(set(inputs).symmetric_difference(earlier_inputs)),
            }
        rows = blocked_rows(conn)
        groups = records(conn, """
            select investigation_classification, count(*) as orders,
                   count(absolute_difference_brl) as measurable_orders,
                   sum(absolute_difference_brl) as absolute_difference_brl,
                   sum(signed_difference_brl) as signed_difference_brl,
                   min(absolute_difference_brl) as minimum_absolute_difference_brl,
                   max(absolute_difference_brl) as maximum_absolute_difference_brl
            from audit_blocked_orders
            group by investigation_classification order by investigation_classification
        """)
    equal(len(rows), reproduced["distinct_gate_orders"], "Export and dbt distinct-order count")
    equal(sum(row["orders"] for row in groups), len(rows), "Disjoint investigation group count")
    examples = trace_examples(snapshot, rows)
    evidence = {"as_of": AS_OF, "sources": inputs_profile, "reproduced": reproduced, "previous": previous,
                "groups": groups, "examples": examples}
    (root / "audit-evidence.json").write_text(json.dumps(evidence, indent=2, default=str), encoding="utf-8")
    write_export(AUDIT_CSV, rows)
    return root, reproduced, previous


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--olist", type=Path, default=ROOT / "data" / "olist")
    parser.add_argument("--workspace-root", type=Path, default=ROOT / "workspace" / "olist-audits")
    parser.add_argument("--previous-workspace", type=Path)
    args = parser.parse_args(argv)
    root, current, previous = run_audit(args.olist, args.workspace_root, args.previous_workspace)
    print(f"Reproduced {current['input_rows']:,} input rows and {current['distinct_gate_orders']} blocked orders "
          f"across {current['gate_dates']} dates. No release was created.")
    if previous is not None:
        print(f"Original run: {previous['distinct_gate_orders']} blocked orders. "
              f"Exact gate match: {previous['exact_gate_match']}. "
              f"Exact delivery checksum and count match: {previous['exact_delivery_match']}.")
    print(f"Export: {AUDIT_CSV}\nEvidence: {root / 'audit-evidence.json'}")


if __name__ == "__main__":
    main()
