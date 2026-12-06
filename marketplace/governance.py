"""Read-only catalogue, lineage and export queries for the Streamlit dashboard."""
import csv
import io
import json

from .store import ROOT


def records(conn, query, params=()):
    result = conn.execute(query, params)
    fields = [item[0] for item in result.description]
    return [dict(zip(fields, row)) for row in result.fetchall()]


def catalogue():
    return json.loads((ROOT / "governance" / "catalog.json").read_text(encoding="utf-8"))


def dataset_edges(nodes):
    names = {row["unique_id"]: row["name"] for row in nodes}
    return [
        (names[dependency], row["name"])
        for row in nodes if row["resource_type"] == "model"
        for dependency in json.loads(row["dependencies"]) if dependency in names
    ]


def downstream(nodes, rule_id):
    rule = next((row for row in nodes if json.loads(row["metadata"]).get("rule_id") == rule_id), None)
    if rule is None:
        return None, []
    names = {row["unique_id"]: row["name"] for row in nodes}
    roots = {names[node] for node in json.loads(rule["dependencies"]) if node in names}
    edges = dataset_edges(nodes)
    visited = set(roots)
    while True:
        expanded = visited | {right for left, right in edges if left in visited}
        if expanded == visited:
            break
        visited = expanded
    return rule, [(left, right) for left, right in edges if left in visited]


def incident_csv(rows):
    if not rows:
        return ""
    buffer = io.StringIO(newline="")
    writer = csv.DictWriter(buffer, fieldnames=list(rows[0]))
    writer.writeheader()
    writer.writerows(rows)
    return buffer.getvalue()
