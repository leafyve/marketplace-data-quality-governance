import csv
import json
import subprocess
import sys
from datetime import timedelta
from decimal import Decimal

import pytest

from marketplace.delivery import OLIST, SOURCES, csv_bytes, prepare_olist, read_delivery, write_delivery
from marketplace.fixtures import CLOCK, FIRST_DAY, clean_rows, fixture, totals
from marketplace.governance import catalogue, downstream, incident_csv, records
from marketplace.pipeline import revise_report, run_pipeline
from marketplace.store import ROOT, Store


def query(workspace, sql, params=()):
    with Store(workspace).open(read_only=True) as conn:
        return conn.execute(sql, params).fetchall()


def test_release_lifecycle(tmp_path):
    inbox, workspace = tmp_path / "inbox", tmp_path / "local"
    second_day = FIRST_DAY + timedelta(days=1)
    other = fixture(inbox, second_day)
    initial = fixture(inbox)
    first = run_pipeline(workspace, [initial, other], as_of=CLOCK)
    assert first.status == "published", first.detail
    assert first.built_dates == [FIRST_DAY, second_day]
    assert totals(workspace) == (4, Decimal("300.00"), Decimal("300.00"), Decimal("0.00"))
    assert "VOLUME_INSUFFICIENT_HISTORY" in first.rules
    initial_rows = query(workspace, "select * from published_daily order by event_date")
    assert query(workspace, "select item_rows, payment_rows from published_reconciliation "
                            "where order_id=?", [f"{FIRST_DAY}-a"]) == [(2, 2)]

    duplicate = fixture(inbox, version=2, fault="duplicate", payments_only=True)
    rejected = run_pipeline(workspace, [duplicate], as_of=CLOCK)
    assert rejected.status == "rejected" and "PAYMENT_KEY" in rejected.rules
    assert query(workspace, "select * from published_daily order by event_date") == initial_rows
    issue = query(workspace, "select issue_id, owner, status, batch from incident_queue "
                             "where rule_id='PAYMENT_KEY'")[0]
    assert issue[1:] == ("Marketplace Data Engineering", "assigned", "2025-01-01/payments/v2")
    archived = query(workspace, "select checksum, row_count, payload from deliveries where sequence=2")[0]
    assert archived == (next(read_delivery(duplicate)).checksum, 4,
                        (duplicate.parent / "payments.csv").read_bytes())

    corrected = fixture(inbox, version=3, fault="correction", payments_only=True, late=True)
    failed = run_pipeline(workspace, [corrected], as_of=CLOCK, fail_publish=True)
    assert failed.status == "publication_failed", failed.detail
    assert query(workspace, "select * from published_daily order by event_date") == initial_rows
    assert query(workspace, "select count(*) from releases") == [(1,)]
    assert query(workspace, "select count(*) from daily_revisions") == [(2,)]
    assert query(workspace, "select count(*) from order_revisions") == [(4,)]
    assert query(workspace, "select status from issues where issue_id=?", [issue[0]]) == [("assigned",)]
    assert query(workspace, "select max(sequence) from source_heads join deliveries using(delivery_id)") == [(1,)]
    retried = run_pipeline(workspace, [corrected], as_of=CLOCK)
    assert retried.status == "published", retried.detail
    assert retried.built_dates == [FIRST_DAY]
    assert {"LATE_FILE", "RECONCILIATION_REVIEW"} <= set(retried.rules)
    assert totals(workspace) == (4, Decimal("305.00"), Decimal("300.00"), Decimal("5.00"))
    assert query(workspace, "select data_release_id from published_daily where event_date=?", [second_day]) == [
        (first.release_id,)
    ]
    assert query(workspace, "select status, resolution_run_id, resolution_release_id from issues "
                            "where issue_id=?", [issue[0]]) == [("resolved", retried.run_id, retried.release_id)]

    no_change = run_pipeline(workspace, [corrected], as_of=CLOCK)
    stale = run_pipeline(workspace, [initial], as_of=CLOCK)
    assert (no_change.status, no_change.built_dates) == ("no_change", [])
    assert (stale.status, stale.built_dates) == ("stale", [])
    assert query(workspace, "select count(*), count(distinct order_id) from published_reconciliation") == [(4, 4)]
    assert query(workspace, "select count(*) from releases") == [(2,)]
    assert totals(workspace)[1] == Decimal("305.00")

    with Store(workspace).open(read_only=True) as conn:
        nodes = records(conn, "select * from dbt_metadata where run_id=?", [rejected.run_id])
        rule, edges = downstream(nodes, "PAYMENT_KEY")
        assert rule["execution_status"] == "fail" and rule["failures"] == 1
        assert ("raw_payments", "payments_per_order") in edges
        assert ("order_reconciliation", "daily_payments") in edges
        issues = records(conn, "select * from incident_queue")
        assert "PAYMENT_KEY" in incident_csv(issues)
        assert len(list(csv.DictReader(incident_csv(issues).splitlines()))) == len(issues)
        assert next(row for row in catalogue() if row["dataset"] == "raw_payments")["owner"]

    kpi = revise_report(workspace, version="v2", actor="Finance", reason="Exclude canceled orders", as_of=CLOCK)
    assert kpi.status == "kpi_changed" and totals(workspace)[1] == Decimal("245.00")
    rollback = revise_report(workspace, target=first.release_id, actor="Reviewer", reason="Audit drill", as_of=CLOCK)
    assert rollback.status == "rolled_back" and totals(workspace)[1] == Decimal("300.00")
    assert query(workspace, "select rollback_target, actor, reason from releases where release_id=?",
                 [rollback.release_id]) == [(first.release_id, "Reviewer", "Audit drill")]
    assert run_pipeline(workspace, [corrected], as_of=CLOCK).release_id == rollback.release_id
    new_day = fixture(inbox, second_day + timedelta(days=1))
    resumed = run_pipeline(workspace, [new_day], as_of=CLOCK)
    assert resumed.status == "published", resumed.detail
    assert resumed.built_dates == [FIRST_DAY, second_day + timedelta(days=1)]
    assert totals(workspace)[1] == Decimal("455.00")


def test_ingestion_faults(tmp_path):
    workspace, inbox = tmp_path / "local", tmp_path / "inbox"
    cases = {"missing_id": "CONTRACT_MISSING_ID", "renamed": "CONTRACT_COLUMNS",
             "malformed": "CONTRACT_AMOUNT"}
    manifests = [fixture(inbox, FIRST_DAY + timedelta(days=i), fault=fault)
                 for i, fault in enumerate(cases)]
    future = fixture(inbox, CLOCK.date(), late=True)
    result = run_pipeline(workspace, [*manifests, future], as_of=CLOCK)
    assert result.status == "rejected" and result.built_dates == []
    assert set(result.rules) == {*cases.values(), "ARRIVAL_IN_FUTURE"}
    assert query(workspace, "select count(*) from deliveries") == [(12,)]
    assert query(workspace, "select count(*) from releases") == [(0,)]
    evidence = query(workspace, "select rule_id, owner, batch, examples from findings where run_id=?", [result.run_id])
    assert all(owner and batch and json.loads(examples) for _, owner, batch, examples in evidence)


def test_dbt_business_rules(tmp_path):
    workspace, inbox = tmp_path / "local", tmp_path / "inbox"
    cases = {"orphan": "PAYMENT_ORDER_RELATIONSHIP", "bad_type": "PAYMENT_TYPE",
             "negative": "PAYMENT_DOMAIN", "material": "RECONCILIATION_BLOCK"}
    manifests = [fixture(inbox, FIRST_DAY + timedelta(days=i), fault=fault)
                 for i, fault in enumerate(cases)]
    result = run_pipeline(workspace, manifests, as_of=CLOCK)
    assert result.status == "rejected", result.detail
    assert set(cases.values()) <= set(result.rules)
    assert query(workspace, "select count(*) from published_daily") == [(0,)]
    failed = dict(query(workspace, "select name, execution_status from dbt_metadata where resource_type='test'"))
    assert failed["payment_order_relationship"] == "fail"
    assert failed["item_key"] == "pass"


def test_volume_warning_and_empty_dates(tmp_path):
    workspace, inbox = tmp_path / "local", tmp_path / "inbox"
    paths = [fixture(inbox, FIRST_DAY + timedelta(days=i), fault="empty" if i == 3 else None)
             for i in range(4)]
    result = run_pipeline(workspace, paths, as_of=CLOCK)
    assert result.status == "published", result.detail
    assert set(result.rules) == {"VOLUME_DROP", "VOLUME_INSUFFICIENT_HISTORY"}
    count, details = query(workspace, "select failing_count, examples from findings where rule_id='VOLUME_DROP'")[0]
    assert count == 1 and json.loads(details)[0]["median"] == 2
    assert query(workspace, "select order_count, payments_kpi_brl from published_daily order by event_date")[-1] == (
        0, Decimal("0.00")
    )


def test_equal_bytes_under_new_revision_and_conflicting_redelivery(tmp_path):
    inbox, workspace = tmp_path / "inbox", tmp_path / "local"
    initial = fixture(inbox)
    original = run_pipeline(workspace, [initial], as_of=CLOCK)
    assert original.status == "published", original.detail
    equivalent = fixture(inbox, version=2, payments_only=True)
    same = run_pipeline(workspace, [equivalent], as_of=CLOCK)
    assert (same.status, same.release_id) == ("no_change", original.release_id)
    conflict = fixture(inbox, version=2, payments_only=True, fault="correction")
    rejected = run_pipeline(workspace, [conflict], as_of=CLOCK)
    assert rejected.status == "rejected" and "SOURCE_SEQUENCE_CONFLICT" in rejected.rules
    assert totals(workspace)[1] == Decimal("150.00")
    assert query(workspace, "select count(distinct checksum) from deliveries where sequence=2") == [(2,)]
    assert run_pipeline(workspace, [initial], as_of=CLOCK).status == "stale"


def test_order_id_cannot_leak_across_dates(tmp_path):
    inbox, workspace = tmp_path / "inbox", tmp_path / "local"
    original = fixture(inbox)
    first = run_pipeline(workspace, [original], as_of=CLOCK)
    assert first.status == "published", first.detail
    next_day = FIRST_DAY + timedelta(days=1)
    moved_duplicate = {
        dataset: (SOURCES[dataset], [
            (*row[:2], f"{next_day} 09:00:00") if dataset == "orders" else row
            for row in rows
        ])
        for dataset, rows in clean_rows(FIRST_DAY).items()
    }
    path = write_delivery(inbox, next_day, 1, CLOCK, "synthetic", moved_duplicate)
    rejected = run_pipeline(workspace, [path], as_of=CLOCK)
    assert rejected.status == "rejected" and "ORDER_KEY_OTHER_DATE" in rejected.rules
    assert totals(workspace)[1] == Decimal("150.00")


def test_simultaneous_replays_publish_one_revision(tmp_path):
    inbox, workspace = tmp_path / "inbox", tmp_path / "local"
    path = fixture(inbox)
    command = [sys.executable, "-m", "marketplace.cli", "--workspace", str(workspace),
               "run", str(path), "--as-of", CLOCK.isoformat()]
    runners = [subprocess.Popen(command, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
               for _ in range(2)]
    results = []
    for runner in runners:
        stdout, stderr = runner.communicate(timeout=150)
        assert runner.returncode == 0, stderr
        results.append(json.loads(stdout))
    assert {result["status"] for result in results} == {"published", "no_change"}
    assert len({result["release_id"] for result in results}) == 1
    assert query(workspace, "select count(*) from releases") == [(1,)]


def test_olist_snapshot_slicing_preserves_files_and_event_dates(tmp_path):
    source, destination = tmp_path / "input", tmp_path / "daily"
    source.mkdir()
    d1, d2 = FIRST_DAY, FIRST_DAY + timedelta(days=1)
    for dataset, filename in OLIST.items():
        records_for_source = [*clean_rows(d1)[dataset], *clean_rows(d2)[dataset]]
        (source / filename).write_bytes(csv_bytes(SOURCES[dataset], records_for_source))
    assert prepare_olist(source, destination) == 2
    for filename in OLIST.values():
        assert (source / filename).read_bytes() == (destination / "_snapshot" / filename).read_bytes()
    paths = sorted(destination.glob("*/v1/delivery.json"))
    for path, day in zip(paths, (d1, d2)):
        assert {item.event_date for item in read_delivery(path)} == {day}
    workspace = tmp_path / "local"
    result = run_pipeline(workspace, paths, as_of=CLOCK)
    assert result.status == "published" and totals(workspace)[1] == Decimal("300.00")
    assert query(workspace, "select distinct dataset_origin from runs") == [("olist",)]


def test_dagster_schedule_selects_late_arrivals(monkeypatch, tmp_path):
    from dagster import build_schedule_context
    from marketplace.orchestration import arrived_deliveries

    inbox = tmp_path / "inbox"
    arrival = fixture(inbox, FIRST_DAY, late=True)
    fixture(inbox, FIRST_DAY + timedelta(days=2))
    monkeypatch.setenv("MKT_WORKSPACE", str(tmp_path / "store"))
    monkeypatch.setenv("MKT_INBOX", str(inbox))
    tick = CLOCK.replace(day=3, minute=15)
    schedule = arrived_deliveries.evaluate_tick(build_schedule_context(scheduled_execution_time=tick))
    config = schedule.run_requests[0].run_config["ops"]["validate_and_publish"]["config"]
    assert config["manifests"] == [str(arrival)]
    assert config["atomic"] is False


def test_dashboard_core_tabs(monkeypatch, tmp_path):
    from streamlit.testing.v1 import AppTest

    inbox, workspace = tmp_path / "inbox", tmp_path / "local"
    path = fixture(inbox)
    result = run_pipeline(workspace, [path], as_of=CLOCK)
    assert result.status == "published", result.detail
    monkeypatch.setattr(sys, "argv", ["dashboard.py"])
    monkeypatch.setenv("MKT_WORKSPACE", str(workspace))
    app = AppTest.from_file(ROOT / "dashboard.py", default_timeout=30).run()
    assert not app.exception
    assert [tab.label for tab in app.tabs] == [
        "Payments report", "Pipeline runs", "Incident queue", "Catalogue and lineage"
    ]
    assert app.metric[0].value == "BRL 150.00"


