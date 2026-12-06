"""Single entry point for archive, validation and atomic release."""
from dataclasses import dataclass
from datetime import datetime, timezone
from uuid import uuid4

from .candidate import collect_dbt, load_candidate, run_dbt, sql_path
from .delivery import SOURCES, read_delivery
from .intake import archive, day_signatures
from .quality import Finding, resolve_issues, volume_check, write_findings
from .store import Store, active_release, point_to, transaction


@dataclass(frozen=True)
class Result:
    run_id: str
    status: str
    release_id: str | None
    affected_dates: list
    built_dates: list
    rules: list
    detail: str = ""


class PublicationFailure(RuntimeError):
    pass


def finish(conn, run_id, as_of, status, dates, built, detail, release_id=None, findings=()):
    conn.execute("""
        update runs set status=?, finished_at=?, release_id=?, affected_dates=?, build_dates=?, detail=?
        where run_id=?
    """, [status, as_of, release_id, dates, built, detail, run_id])
    return Result(run_id, status, release_id, dates, built, sorted({f.rule for f in findings}), detail)


def apply_heads(conn, changes):
    conn.executemany("insert or replace into source_heads values (?, ?, ?)", [
        (day, dataset, row[0]) for (day, dataset), row in changes.items()
    ])


def add_release(conn, run_id, as_of, parent, *, target=None, actor="pipeline",
                reason="Validated source delivery", version=None):
    release_id = uuid4().hex
    mapping_source = target or parent
    if version is None:
        version = (conn.execute("select kpi_version from releases where release_id=?",
                                [mapping_source]).fetchone()[0] if mapping_source else "v1")
    conn.execute("insert into releases values (?, ?, ?, ?, ?, ?, ?, ?)",
                 [release_id, run_id, as_of, parent, target, actor, reason, version])
    if mapping_source:
        conn.execute("""
            insert into release_partitions
            select ?, event_date, data_release_id, input_signature, input_ids
            from release_partitions where release_id=?
        """, [release_id, mapping_source])
    return release_id


def publish(conn, path, run_id, as_of, dates, changes, proposed, signatures, findings, fail_publish):
    conn.execute(f"attach {sql_path(path)} as candidate (read_only)")
    try:
        with transaction(conn):
            release_id = add_release(conn, run_id, as_of, active_release(conn))
            apply_heads(conn, changes)
            conn.execute("delete from source_order_keys where event_date in (select unnest(?::date[]))", [dates])
            conn.execute("insert into source_order_keys select order_id, event_date from candidate.raw_orders")
            conn.execute("insert into daily_revisions select ?, * from candidate.daily_payments", [release_id])
            conn.execute("insert into order_revisions select ?, * from candidate.order_reconciliation", [release_id])
            conn.executemany("insert or replace into release_partitions values (?, ?, ?, ?, ?)", [
                (release_id, day, release_id, signatures[day], [proposed[day, source][0] for source in SOURCES])
                for day in dates
            ])
            point_to(conn, release_id)
            if fail_publish:
                raise PublicationFailure("Injected after pointer and report writes, before commit")
            scopes = {(day, dataset) for day in dates for dataset in (*SOURCES, "reconciliation")}
            scopes.update((day, dataset, "delivery") for day, dataset in changes)
            resolve_issues(conn, run_id, release_id, as_of, scopes, findings)
            return finish(conn, run_id, as_of, "published", sorted({key[0] for key in changes}), dates,
                          "Validated report and revision committed", release_id, findings)
    finally:
        conn.execute("detach candidate")


def run_pipeline(workspace, manifests, *, as_of=None, fail_publish=False):
    as_of = as_of or datetime.now(timezone.utc)
    if as_of.utcoffset() is None:
        raise ValueError("Run time must include a UTC offset")
    store = Store(workspace)
    run_id = uuid4().hex
    with store.writer():
        store.initialize()
        return _run(store, run_id, manifests, as_of, fail_publish)


def _run(store, run_id, manifests, as_of, fail_publish):
    affected, built, findings = [], [], []
    publishing = False
    with store.open() as conn:
        conn.execute("insert into runs (run_id, status, started_at) values (?, 'started', ?)",
                     [run_id, as_of])
    try:
        inputs = [item for manifest in manifests for item in read_delivery(manifest)]
        keys = {(item.event_date, item.dataset) for item in inputs}
        origins = {item.origin for item in inputs}
        if not inputs or len(keys) != len(inputs) or len(origins) != 1:
            raise ValueError("Provide one origin and at most one revision per source/date per run")
        affected = sorted({item.event_date for item in inputs})
        with store.open() as conn:
            with transaction(conn):
                conn.execute("update runs set dataset_origin=? where run_id=?", [origins.pop(), run_id])
                heads, changes, parsed, findings, decisions = archive(conn, run_id, inputs, as_of)
            proposed = heads | changes
            signatures = day_signatures(proposed)
            before = day_signatures(heads)
            changed_days = sorted({day for day, _ in changes})
            for day in changed_days:
                for source in SOURCES:
                    if (day, source) not in proposed:
                        findings.append(Finding("MISSING_SOURCE", source, day, f"{day}/{source}",
                                                [{"required_source": source}]))
            if not any(f.severity == "blocking" for f in findings):
                counts = {day: row[3] for (day, source), row in proposed.items() if source == "orders"}
                for item in inputs:
                    if item.dataset == "orders" and (item.event_date, item.dataset) in changes:
                        warning = volume_check(item, counts)
                        if warning:
                            findings.append(warning)
            if any(f.severity == "blocking" for f in findings):
                with transaction(conn):
                    write_findings(conn, run_id, as_of, findings)
                    return finish(conn, run_id, as_of, "rejected", affected, [],
                                  "Ingestion validation rejected the candidate", findings=findings)

            if not any(signatures[day] != before.get(day) for day in changed_days):
                with transaction(conn):
                    write_findings(conn, run_id, as_of, findings)
                    if changes:
                        apply_heads(conn, changes)
                    status = "stale" if not changes and "stale" in decisions else "no_change"
                    return finish(conn, run_id, as_of, status, affected, [], ", ".join(decisions),
                                  active_release(conn), findings)
            published = dict(conn.execute("""
                select event_date, input_signature from release_partitions where release_id=?
            """, [active_release(conn)]).fetchall())
            dates = sorted(day for day, signature in signatures.items()
                           if published.get(day) != signature or before.get(day) != signature)
            folder = store.path / "runs" / run_id
            folder.mkdir(parents=True)
            path = load_candidate(conn, folder, dates, proposed, parsed)
            built = dates
        manifest, statuses = run_dbt(folder, path)
        metadata, dbt_findings, errors = collect_dbt(path, manifest, statuses, dates, proposed)
        findings.extend(dbt_findings)
        with store.open() as conn:
            with transaction(conn):
                conn.executemany("insert into dbt_metadata values (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                                 [(run_id, *row) for row in metadata])
                write_findings(conn, run_id, as_of, findings)
            if errors or any(f.severity == "blocking" for f in findings):
                return finish(conn, run_id, as_of, "failed" if errors else "rejected", affected, built,
                              "; ".join(errors) or "dbt tests rejected the candidate", findings=findings)
            publishing = True
            return publish(conn, path, run_id, as_of, dates, changes, proposed, signatures, findings, fail_publish)
    except Exception as exc:
        with store.open() as conn:
            with transaction(conn):
                if findings and not conn.execute("select 1 from findings where run_id=? limit 1",
                                                 [run_id]).fetchone():
                    write_findings(conn, run_id, as_of, findings)
                status = "publication_failed" if publishing else "failed"
                return finish(conn, run_id, as_of, status, affected, built,
                              f"{type(exc).__name__}: {exc}", findings=findings)


def revise_report(workspace, *, actor, reason, target=None, version=None, as_of=None):
    if not actor.strip() or not reason.strip() or (target is None) == (version is None):
        raise ValueError("Provide actor, reason and exactly one rollback target or KPI version")
    if version is not None and version not in ("v1", "v2"):
        raise ValueError("KPI version must be v1 or v2")
    store = Store(workspace)
    as_of = as_of or datetime.now(timezone.utc)
    run_id = uuid4().hex
    with store.writer():
        store.initialize()
        with store.open() as conn, transaction(conn):
            parent = active_release(conn)
            if not parent or (target and not conn.execute(
                    "select 1 from releases where release_id=?", [target]).fetchone()):
                raise ValueError("A published revision is required")
            conn.execute("insert into runs (run_id, status, started_at) values (?, 'started', ?)", [run_id, as_of])
            release_id = add_release(conn, run_id, as_of, parent, target=target, actor=actor,
                                     reason=reason, version=version)
            point_to(conn, release_id)
            return finish(conn, run_id, as_of, "rolled_back" if target else "kpi_changed",
                          [], [], reason, release_id)



