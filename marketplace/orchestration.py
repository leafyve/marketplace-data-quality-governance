"""Dagster job and arrival schedule using the same entry point as the CLI."""
import argparse
import os
from dataclasses import asdict
from datetime import date, timedelta
from pathlib import Path

from dagster import Config, Definitions, Failure, RunRequest, SkipReason, job, op, schedule

from .delivery import delivery_paths, read_delivery, utc
from .pipeline import run_pipeline


class PipelineConfig(Config):
    workspace: str
    manifests: list[str]
    as_of: str
    atomic: bool = True


@op
def validate_and_publish(context, config: PipelineConfig):
    clock = utc(config.as_of)
    batches = [config.manifests] if config.atomic else [[path] for path in config.manifests]
    results = []
    for batch in batches:
        result = run_pipeline(config.workspace, batch, as_of=clock)
        context.log.info(f"{result.status} | pipeline run {result.run_id} | {result.detail}")
        results.append(asdict(result))
    failures = [row for row in results if row["status"] in {"rejected", "failed", "publication_failed"}]
    if failures:
        raise Failure(f"{len(failures)} of {len(results)} pipeline invocations failed validation or publication")
    return results


@job
def marketplace_release():
    validate_and_publish()


def config_for(workspace, paths, clock, atomic):
    return {"ops": {"validate_and_publish": {"config": {
        "workspace": str(workspace), "manifests": [str(path) for path in paths],
        "as_of": clock, "atomic": atomic,
    }}}}


@schedule(job=marketplace_release, cron_schedule="15 12 * * *", execution_timezone="UTC")
def arrived_deliveries(context):
    workspace = Path(os.getenv("MKT_WORKSPACE", "workspace/local")).resolve()
    inbox = Path(os.getenv("MKT_INBOX", "workspace/inbox")).resolve()
    tick = context.scheduled_execution_time
    if tick is None:
        return SkipReason("Schedule tick timestamp is required")
    paths = [
        path for path in delivery_paths(inbox)
        if any(tick - timedelta(days=1) < item.arrived_at <= tick for item in read_delivery(path))
    ]
    if not paths:
        return SkipReason("No deliveries declared an arrival in this UTC window")
    return RunRequest(run_key=tick.isoformat(), run_config=config_for(workspace, paths, tick.isoformat(), False))


defs = Definitions(jobs=[marketplace_release], schedules=[arrived_deliveries])


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", required=True)
    parser.add_argument("--as-of", required=True)
    action = parser.add_subparsers(dest="action", required=True)
    run = action.add_parser("run")
    run.add_argument("manifest")
    backfill = action.add_parser("backfill")
    backfill.add_argument("inbox")
    backfill.add_argument("--start", required=True, type=date.fromisoformat)
    backfill.add_argument("--end", required=True, type=date.fromisoformat)
    args = parser.parse_args(argv)
    paths = ([args.manifest] if args.action == "run"
             else delivery_paths(args.inbox, args.start, args.end))
    if not paths:
        parser.error("No deliveries found in the requested range")
    result = marketplace_release.execute_in_process(
        run_config=config_for(args.workspace, paths, args.as_of, True), raise_on_error=False,
    )
    if result.success:
        for output in result.output_for_node("validate_and_publish"):
            print(f"Dagster {args.action}: {output['status']} | "
                  f"built={len(output['built_dates'])} | release={output['release_id']}")
    return int(not result.success)


if __name__ == "__main__":
    raise SystemExit(main())
