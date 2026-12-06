"""Preserve incoming bytes and choose proposed source heads."""
from collections import defaultdict
from hashlib import sha256

from .delivery import SOURCES
from .quality import Finding, arrival_checks, contract


def head_rows(conn):
    return conn.execute("""
        select d.event_date, d.dataset, d.delivery_id, d.sequence, d.checksum, d.row_count, d.origin
        from source_heads h join deliveries d using (delivery_id)
    """).fetchall()


def archive(conn, run_id, inputs, as_of):
    heads = {(row[0], row[1]): row[2:] for row in head_rows(conn)}
    accepted_origins = {row[-1] for row in heads.values()}
    changes, rows_by_id, findings, dispositions = {}, {}, [], []
    for item in inputs:
        scope = item.event_date, item.dataset
        current = heads.get(scope)
        delivery_id = sha256(f"{item.origin}/{item.batch}/{item.checksum}".encode()).hexdigest()
        previous = conn.execute("""
            select checksum from source_sequences where origin=? and event_date=? and dataset=? and sequence=?
        """, [item.origin, *scope, item.sequence]).fetchall()
        conn.execute("insert into source_sequences values (?, ?, ?, ?, ?) on conflict do nothing",
                     [item.origin, *scope, item.sequence, item.checksum])
        rows, row_count, violations = contract(item)
        conn.execute("""
            insert into deliveries values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) on conflict do nothing
        """, [delivery_id, *scope, item.sequence, item.arrived_at, item.origin,
              item.filename, item.checksum, row_count, item.payload])

        if accepted_origins and item.origin not in accepted_origins:
            decision = "origin_conflict"
            findings.append(Finding("ORIGIN_CONFLICT", item.dataset, item.event_date, item.batch,
                                    [{"incoming": item.origin, "workspace": sorted(accepted_origins)}]))
        elif current and item.sequence < current[1]:
            decision = "stale"
        elif (current and item.sequence == current[1] and item.checksum != current[2]
              or previous and (item.checksum,) not in previous):
            decision = "sequence_conflict"
            findings.append(Finding("SOURCE_SEQUENCE_CONFLICT", item.dataset, item.event_date, item.batch,
                                    [{"incoming": item.checksum, "retained": [r[0] for r in previous]}]))
        elif current and item.sequence == current[1]:
            decision = "identical"
        else:
            decision = "correction" if current else "new"
            if current and item.checksum == current[2]:
                decision = "equivalent_revision"
            changes[scope] = (delivery_id, item.sequence, item.checksum, row_count, item.origin)
            rows_by_id[delivery_id] = rows
            findings.extend(violations)
            findings.extend(arrival_checks(item, as_of))
        conn.execute("insert into run_inputs values (?, ?, ?, ?)",
                     [run_id, delivery_id, decision, item.arrived_at])
        dispositions.append(decision)
    return heads, changes, rows_by_id, findings, dispositions


def day_signatures(heads):
    parts = defaultdict(dict)
    for (day, dataset), (_, _, checksum, _, _) in heads.items():
        parts[day][dataset] = checksum
    return {
        day: sha256("|".join(f"{dataset}:{checksum}" for dataset, checksum in sorted(files.items()))
                    .encode()).hexdigest()
        for day, files in parts.items() if set(files) == set(SOURCES)
    }

