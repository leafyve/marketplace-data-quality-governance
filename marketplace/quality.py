"""CSV contracts and run-scoped incident evidence."""
import csv
import io
import json
import re
from dataclasses import dataclass
from datetime import datetime, time, timedelta, timezone
from decimal import Decimal
from statistics import median
from uuid import uuid4

from .delivery import SOURCES

DATA_OWNER = "Marketplace Data Engineering"
FINANCE_OWNER = "Finance Analytics"
REPORT = "daily_payments"
MONEY = re.compile(r"[+-]?\d{1,16}(?:\.\d{1,2})?\Z", re.ASCII)
INTEGER = re.compile(r"\d{1,9}\Z", re.ASCII)
TYPES = {
    "orders": (str, str, datetime.fromisoformat),
    "items": (str, int, Decimal, Decimal),
    "payments": (str, int, str, int, Decimal),
}


@dataclass(frozen=True)
class Finding:
    rule: str
    dataset: str
    date: object
    batch: str
    examples: list
    count: int = 1
    severity: str = "blocking"
    owner: str = DATA_OWNER
    report: str = REPORT


def contract(item):
    groups = {}

    def note(rule, sample):
        count, examples = groups.setdefault(rule, (0, []))
        if len(examples) < 5:
            examples.append(sample)
        groups[rule] = (count + 1, examples)

    fields = SOURCES[item.dataset]
    rows, count = [], 0
    try:
        reader = csv.reader(io.StringIO(item.payload.decode("utf-8-sig"), newline=""), strict=True)
        header = next(reader, [])
        valid_header = len(header) == len(set(header)) and set(fields) <= set(header)
        if not valid_header:
            note("CONTRACT_COLUMNS", {"required": fields, "actual": header})
        for raw in reader:
            count += 1
            if len(raw) != len(header):
                note("CONTRACT_CSV", {"line": reader.line_num, "field_count": len(raw)})
                continue
            if not valid_header:
                continue
            values = dict(zip(header, raw))
            parsed = []
            for field, convert in zip(fields, TYPES[item.dataset]):
                value = values[field].strip()
                example = {"line": reader.line_num, "order_id": values.get("order_id"),
                           "column": field, "value": value}
                if not value:
                    note("CONTRACT_MISSING_ID" if field == "order_id" else "CONTRACT_REQUIRED", example)
                    continue
                if convert is Decimal and not MONEY.fullmatch(value):
                    note("CONTRACT_AMOUNT", example)
                    continue
                if convert is int and not INTEGER.fullmatch(value):
                    note("CONTRACT_TYPE", example)
                    continue
                try:
                    typed = convert(value)
                    if isinstance(typed, datetime):
                        if typed.tzinfo is not None:
                            raise ValueError("Expected a local purchase timestamp")
                        if typed.date() != item.event_date:
                            note("CONTRACT_EVENT_DATE", example)
                    parsed.append(typed)
                except ValueError:
                    note("CONTRACT_TYPE", example)
            if len(parsed) == len(fields):
                rows.append(tuple(parsed))
    except (csv.Error, UnicodeError) as exc:
        note("CONTRACT_CSV", {"detail": str(exc)})
        count = None
    findings = [
        Finding(rule, item.dataset, item.event_date, item.batch, examples, count)
        for rule, (count, examples) in groups.items()
    ]
    return rows, count, findings


def arrival_checks(item, as_of):
    deadline = datetime.combine(item.event_date + timedelta(days=1), time(12), timezone.utc)
    example = {"arrival_utc": item.arrived_at, "deadline_utc": deadline, "as_of_utc": as_of}
    if item.arrived_at > as_of:
        return [Finding("ARRIVAL_IN_FUTURE", item.dataset, item.event_date, item.batch, [example])]
    if item.arrived_at > deadline:
        return [Finding("LATE_FILE", item.dataset, item.event_date, item.batch, [example], severity="warning")]
    return []


def volume_check(item, daily_counts):
    history = sorted(((day, count) for day, count in daily_counts.items() if day < item.event_date),
                     reverse=True)[:7]
    current = daily_counts[item.event_date]
    evidence = {"current": current, "prior": history}
    if len(history) < 3:
        return Finding("VOLUME_INSUFFICIENT_HISTORY", "orders", item.event_date,
                       item.batch, [evidence], severity="info")
    baseline = median(count for _, count in history)
    if current * 2 < baseline:
        evidence["median"] = baseline
        return Finding("VOLUME_DROP", "orders", item.event_date, item.batch, [evidence], severity="warning")
    return None


def write_findings(conn, run_id, as_of, findings):
    for finding in findings:
        finding_id = uuid4().hex
        conn.execute("insert into findings values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", [
            finding_id, run_id, finding.rule, finding.severity, finding.owner, finding.date,
            finding.dataset, finding.batch, finding.report, finding.count,
            json.dumps(finding.examples, default=str), as_of,
        ])
        if finding.severity == "info":
            continue
        match = conn.execute("""
            select issue_id from issues
            where rule_id=? and event_date=? and dataset=? and status='assigned'
        """, [finding.rule, finding.date, finding.dataset]).fetchone()
        if match:
            issue_id = match[0]
            conn.execute("update issues set updated_at=?, latest_finding_id=? where issue_id=?",
                         [as_of, finding_id, issue_id])
            status = "observed_again"
        else:
            issue_id = uuid4().hex
            conn.execute("insert into issues values (?, ?, ?, ?, ?, ?, 'assigned', ?, ?, ?, ?, null, null)", [
                issue_id, finding.rule, finding.severity, finding.owner, finding.date,
                finding.dataset, as_of, as_of, finding_id, finding_id,
            ])
            status = "assigned"
        conn.execute("insert into issue_events values (?, ?, ?, ?, ?)",
                     [issue_id, as_of, status, run_id, finding_id])


def resolve_issues(conn, run_id, release_id, as_of, checked_scopes, findings):
    failing_scopes = {(f.rule, f.date, f.dataset) for f in findings}
    delivery_rules = {"VOLUME_DROP", "LATE_FILE", "ARRIVAL_IN_FUTURE", "SOURCE_SEQUENCE_CONFLICT",
                      "ORIGIN_CONFLICT", "MISSING_SOURCE"}
    for issue_id, rule, day, dataset in conn.execute("""
        select issue_id, rule_id, event_date, dataset from issues where status='assigned'
    """).fetchall():
        requires_delivery = rule.startswith("CONTRACT_") or rule in delivery_rules
        if ((day, dataset) in checked_scopes and (rule, day, dataset) not in failing_scopes
                and (not requires_delivery
                     or (day, dataset, "delivery") in checked_scopes)):
            conn.execute("""
                update issues set status='resolved', updated_at=?, resolution_run_id=?, resolution_release_id=?
                where issue_id=?
            """, [as_of, run_id, release_id, issue_id])
            conn.execute("insert into issue_events values (?, ?, 'resolved', ?, ?)",
                         [issue_id, as_of, run_id, release_id])

