"""Load an isolated candidate and collect dbt artifacts and test evidence."""
import csv
import json
import os
import subprocess
import sys
from collections import defaultdict

import duckdb

from .delivery import Input, SOURCES
from .quality import Finding, contract
from .store import ROOT

RAW_TYPES = {
    "orders": "order_id varchar, order_status varchar, order_purchase_timestamp timestamp",
    "items": "order_id varchar, order_item_id integer, price decimal(18,2), freight_value decimal(18,2)",
    "payments": ("order_id varchar, payment_sequential integer, payment_type varchar, "
                 "payment_installments integer, payment_value decimal(18,2)"),
}


def sql_path(path):
    return "'" + str(path).replace("'", "''") + "'"


def load_candidate(conn, folder, dates, heads, parsed):
    path = folder / "candidate.duckdb"
    with duckdb.connect(str(path), config={"threads": 2}) as candidate:
        candidate.execute("create table report_dates (event_date date primary key)")
        candidate.executemany("insert into report_dates values (?)", [(day,) for day in dates])
        for dataset in SOURCES:
            candidate.execute(f"create table raw_{dataset} (event_date date, {RAW_TYPES[dataset]})")
            data = folder / f"{dataset}.typed.csv"
            with data.open("w", newline="", encoding="utf-8") as handle:
                writer = csv.writer(handle)
                for day in dates:
                    delivery_id = heads[day, dataset][0]
                    rows = parsed.get(delivery_id)
                    if rows is None:
                        sequence, arrived_at, origin, filename, payload = conn.execute("""
                            select sequence, arrived_at, origin, filename, payload
                            from deliveries where delivery_id=?
                        """, [delivery_id]).fetchone()
                        rows, _, failures = contract(Input(day, dataset, sequence, arrived_at,
                                                          origin, filename, payload))
                        if failures:
                            raise RuntimeError(f"Retained delivery failed its contract: {delivery_id}")
                    writer.writerows((day, *row) for row in rows)
            if data.stat().st_size:
                candidate.execute(f"copy raw_{dataset} from {sql_path(data)} (format csv, header false)")
            data.unlink()
        # Cross-partition uniqueness is checked against accepted source keys.
        keys = folder / "unaffected.csv"
        conn.execute(f"""
            copy (select * from source_order_keys where event_date not in (select unnest(?::date[])))
            to {sql_path(keys)} (format csv, header true)
        """, [dates])
        candidate.execute("create table unaffected_order_keys (order_id varchar, event_date date)")
        candidate.execute(f"copy unaffected_order_keys from {sql_path(keys)} (format csv, header true)")
        keys.unlink()
    return path


def run_dbt(folder, path):
    return invoke_dbt(folder, ROOT / "transform", {"MKT_CANDIDATE": str(path)})


def invoke_dbt(folder, profiles, overrides):
    project = ROOT / "transform"
    target_path = folder / "target"
    env = dict(os.environ, DBT_SEND_ANONYMOUS_USAGE_STATS="false",
               PYTHONIOENCODING="utf-8")
    env.update(overrides)
    statuses = {}
    for command in ("run", "test"):
        result = subprocess.run(
            [sys.executable, "-c", "from dbt.cli.main import cli; cli()", command,
             "--project-dir", str(project), "--profiles-dir", str(profiles),
             "--target-path", str(target_path), "--log-path", str(folder / "dbt-logs"), "--no-use-colors"],
            env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8",
            errors="replace", timeout=240, check=False,
        )
        (folder / f"dbt-{command}.log").write_text(result.stdout, encoding="utf-8")
        artifact = target_path / "run_results.json"
        if not artifact.is_file() or result.returncode not in ((0,) if command == "run" else (0, 1)):
            raise RuntimeError(f"dbt {command} failed. See {folder / f'dbt-{command}.log'}")
        data = json.loads(artifact.read_text(encoding="utf-8"))
        artifact.replace(target_path / f"{command}_results.json")
        statuses.update((record["unique_id"], record) for record in data["results"])
    return json.loads((target_path / "manifest.json").read_text(encoding="utf-8")), statuses


def collect_dbt(path, manifest, statuses, dates, heads):
    metadata, findings = [], []
    errors = []
    if not any(node.get("resource_type") == "test" for node in manifest["nodes"].values()):
        raise RuntimeError("No dbt validation rules were discovered")
    with duckdb.connect(str(path), read_only=True, config={"threads": 2}) as conn:
        for node in list(manifest["nodes"].values()) + list(manifest["sources"].values()):
            uid = node["unique_id"]
            result = statuses.get(uid, {})
            meta = node.get("meta") or node.get("config", {}).get("meta") or {}
            status = result.get("status")
            metadata.append((uid, node["resource_type"], node["name"], node.get("description"),
                             json.dumps(node.get("depends_on", {}).get("nodes", [])),
                             json.dumps(meta), status, result.get("failures")))
            if node["resource_type"] != "test" or status == "pass":
                continue
            if status not in {"fail", "warn"} or not node.get("compiled_code"):
                errors.append(f"{uid}: {status or 'not executed'}")
                continue
            dataset = meta["dataset"]
            sql = node["compiled_code"].strip().rstrip(";")
            relation = f"({sql}) failures"
            failure_counts = conn.execute(f"select event_date, count(*) from {relation} group by 1").fetchall()
            examples = defaultdict(list)
            result_rows = conn.execute(f"""
                select * from {relation}
                qualify row_number() over(partition by event_date order by order_id) <= 5
            """)
            columns = [column[0] for column in result_rows.description]
            for row in result_rows.fetchall():
                examples[row[columns.index("event_date")]].append(dict(zip(columns, row)))
            for day, count in failure_counts:
                if day not in dates:
                    raise RuntimeError(f"Rule {uid} returned an unbuilt partition: {day}")
                if dataset == "reconciliation":
                    batch = ", ".join(f"{day}/{source}/v{heads[day, source][1]}" for source in SOURCES)
                else:
                    batch = f"{day}/{dataset}/v{heads[day, dataset][1]}"
                findings.append(Finding(meta["rule_id"], dataset, day, batch, examples[day], count,
                                        "warning" if status == "warn" else "blocking", meta["owner"],
                                        meta["affected_report"]))
    return metadata, findings, errors


