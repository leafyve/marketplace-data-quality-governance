"""Run isolated staged ingestion, shared dbt tests and transactional publication in Snowflake."""
import argparse
import os
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from uuid import uuid4

from .candidate import RAW_TYPES, invoke_dbt
from .delivery import SOURCES, csv_bytes, read_delivery
from .fixtures import fixture
from .quality import contract
from .store import ROOT

EXTENSION = ROOT / "snowflake"
CONNECTION_FIELDS = ("account", "user", "role", "database", "warehouse")


def prepare_case(folder, manifest):
    typed = folder / "typed"
    typed.mkdir(parents=True)
    inputs = list(read_delivery(manifest))
    checksums = []
    for item in inputs:
        rows, count, findings = contract(item)
        if findings:
            raise ValueError(f"{item.batch}: {[finding.rule for finding in findings]}")
        fields = ("event_date", *SOURCES[item.dataset])
        path = typed / f"{item.dataset}.csv"
        path.write_bytes(csv_bytes(fields, ((item.event_date, *row) for row in rows)))
        checksums.append((item.dataset, item.checksum))
    signature = sha256(repr(sorted(checksums)).encode()).hexdigest()
    return inputs, signature


def put(cursor, path, stage_prefix):
    escaped = path.resolve().as_posix().replace("'", "''")
    cursor.execute(f"put 'file://{escaped}' @delivery_stage/{stage_prefix}/ "
                   "auto_compress=false overwrite=false")
    if not any(str(row[6]).upper() == "UPLOADED" for row in cursor.fetchall()):
        raise RuntimeError(f"Stage upload did not complete for {path.name}")


def load_case(cursor, attempt, folder, inputs):
    copy_sql = (EXTENSION / "copy_into.sql").read_text(encoding="utf-8")
    cursor.execute("delete from report_dates")
    cursor.execute("insert into report_dates values (%s)", (inputs[0].event_date,))
    for item in inputs:
        dataset = item.dataset
        original = folder / f"{dataset}.original.csv"
        original.write_bytes(item.payload)
        put(cursor, original, f"{attempt}/original")
        put(cursor, folder / "typed" / f"{dataset}.csv", f"{attempt}/typed")
        cursor.execute(f"create or replace table raw_{dataset} (event_date date, {RAW_TYPES[dataset]})")
        cursor.execute(copy_sql.format(dataset=dataset, attempt=attempt))
        copied = cursor.fetchall()
        count = cursor.execute(f"select count(*) from raw_{dataset}").fetchone()[0]
        if not copied or copied[0][1].upper() != "LOADED" or copied[0][3] != count:
            raise RuntimeError(f"COPY INTO did not confirm a full load of {dataset}: {copied}")
        cursor.execute("""
            insert into staged_input_log
            (attempt, event_date, dataset, source_sequence, declared_arrival, source_checksum, staged_rows)
            select %s, %s, %s, %s, to_timestamp_tz(%s), %s, %s
        """, (attempt, item.event_date, dataset, item.sequence, item.arrived_at.isoformat(),
              item.checksum, count))


def publish(cursor, signature, reason, *, fail=False):
    revision = uuid4().hex
    cursor.execute("begin transaction")
    try:
        cursor.execute("insert into release_log (release_id, input_signature, release_reason) values (%s,%s,%s)",
                       (revision, signature, reason))
        cursor.execute("insert into report_revisions select %s, d.* from daily_payments d", (revision,))
        cursor.execute("delete from report_pointer")
        cursor.execute("insert into report_pointer values (%s)", (revision,))
        if fail:
            raise RuntimeError("Injected publication failure")
        cursor.execute("commit")
    except BaseException:
        cursor.execute("rollback")
        raise
    return revision


def read_report(cursor):
    return cursor.execute("""
        select coalesce(sum(recorded_brl), 0), coalesce(sum(unexplained_brl), 0)
        from published_daily
    """).fetchone()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args(argv)
    settings = {name: os.getenv(f"SNOWFLAKE_{name.upper()}") for name in CONNECTION_FIELDS}
    missing = [f"SNOWFLAKE_{key.upper()}" for key, value in settings.items() if not value]
    if missing:
        parser.exit(2, f"Snowflake connection settings are missing: {', '.join(missing)}\n")
    import snowflake.connector

    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    schema = "MKT_DQ_" + uuid4().hex[:12].upper()
    with snowflake.connector.connect(**settings, authenticator="externalbrowser") as conn:
        with conn.cursor() as cur:
            cur.execute(f"create schema {schema}")
            cur.execute(f"use schema {schema}")
            print(f"Snowflake sandbox schema: {schema}", flush=True)
            for statement in (EXTENSION / "bootstrap.sql").read_text(encoding="utf-8").split(";"):
                if statement.strip():
                    cur.execute(statement)
            signatures = {}
            cases = (("clean", 1, None), ("duplicate", 2, "duplicate"), ("correction", 3, "correction"))
            for attempt, version, fault in cases:
                manifest = fixture(output / "inbox", version=version, fault=fault)
                folder = output / attempt
                inputs, signature = prepare_case(folder, manifest)
                signatures[attempt] = signature
                load_case(cur, attempt, folder, inputs)
                _, results = invoke_dbt(folder, EXTENSION, {"SNOWFLAKE_SCHEMA": schema})
                failures = {uid.rsplit(".", 1)[-1] for uid, result in results.items()
                            if result["status"] == "fail"}
                errors = {uid for uid, result in results.items()
                          if result["status"] not in {"success", "pass", "warn", "fail"}}
                tests = [uid for uid in results if uid.startswith("test.")]
                if errors or len(tests) != 12:
                    raise RuntimeError(f"Snowflake dbt execution error or missing tests: {errors}")
                if attempt == "duplicate":
                    if "payment_key" not in failures or read_report(cur) != (Decimal("150"), Decimal("0")):
                        raise RuntimeError("Duplicate case did not protect the first release")
                    print("Duplicate rejected · last published KPI BRL 150.00")
                    continue
                if failures:
                    raise RuntimeError(f"Unexpected blocking rule(s): {failures}")
                if attempt == "correction":
                    try:
                        publish(cur, signature, "Failure before commit", fail=True)
                    except RuntimeError as exc:
                        if str(exc) != "Injected publication failure":
                            raise
                    if read_report(cur) != (Decimal("150"), Decimal("0")):
                        raise RuntimeError("Snowflake failure test did not preserve the report")
                revision = publish(cur, signature, attempt)
                total, unexplained = read_report(cur)
                expected = (Decimal("150"), Decimal("0")) if attempt == "clean" else (Decimal("155"), Decimal("5"))
                if (total, unexplained) != expected:
                    raise RuntimeError(f"Unexpected {attempt} report: {total}, {unexplained}")
                print(f"{attempt} published · BRL {total:.2f} · revision {revision}")
            _, replay_signature = prepare_case(output / "replay", manifest)
            accepted = cur.execute("""
                select r.input_signature from release_log r join report_pointer p using (release_id)
            """).fetchone()[0]
            if replay_signature != accepted or accepted != signatures["correction"]:
                raise RuntimeError("Identical replay did not match the accepted input signature")
            if cur.execute("select count(*) from release_log").fetchone()[0] != 2:
                raise RuntimeError("Unexpected Snowflake release count")
            print("Identical replay · unchanged at BRL 155.00 · two committed releases")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
