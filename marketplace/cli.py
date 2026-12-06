"""Command line for deterministic replay, backfill and governed releases."""
import argparse
import json
from dataclasses import asdict
from datetime import date, datetime, timezone

from .delivery import delivery_paths, prepare_olist, utc
from .fixtures import FIRST_DAY, demo, fixture
from .pipeline import revise_report, run_pipeline

FAILURE = {"rejected", "failed", "publication_failed"}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", default="workspace/local")
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("run", help="Apply one or more non-overlapping manifests atomically")
    run.add_argument("manifest", nargs="+")
    run.add_argument("--as-of", type=utc)
    run.add_argument("--fail-publish", action="store_true", help="Demonstrate a rollback of uncommitted writes")
    for name in ("replay", "backfill"):
        command = sub.add_parser(name)
        command.add_argument("inbox")
        command.add_argument("--start", type=date.fromisoformat)
        command.add_argument("--end", type=date.fromisoformat)
        command.add_argument("--as-of", type=utc)
    prep = sub.add_parser("prepare-olist")
    prep.add_argument("input")
    prep.add_argument("inbox")
    synthetic = sub.add_parser("fixture")
    synthetic.add_argument("inbox")
    synthetic.add_argument("--day", type=date.fromisoformat, default=FIRST_DAY)
    synthetic.add_argument("--version", type=int, default=1)
    synthetic.add_argument("--fault", choices=[
        "duplicate", "orphan", "missing_id", "malformed", "renamed", "bad_type",
        "negative", "material", "correction", "empty",
    ])
    synthetic.add_argument("--payments-only", action="store_true")
    synthetic.add_argument("--late", action="store_true")
    for name in ("rollback", "set-kpi"):
        command = sub.add_parser(name)
        command.add_argument("revision" if name == "rollback" else "version")
        command.add_argument("--actor", required=True)
        command.add_argument("--reason", required=True)
    sub.add_parser("demo")
    args = parser.parse_args(argv)
    try:
        if args.command == "demo":
            demo(args.workspace)
            return 0
        if args.command == "prepare-olist":
            days = prepare_olist(args.input, args.inbox)
            print(f"Prepared {days} Olist daily deliveries with simulated arrivals")
            return 0
        if args.command == "fixture":
            print(fixture(args.inbox, args.day, args.version, fault=args.fault,
                          payments_only=args.payments_only, late=args.late))
            return 0
        if args.command == "run":
            results = [run_pipeline(args.workspace, args.manifest, as_of=args.as_of,
                                    fail_publish=args.fail_publish)]
        elif args.command in ("replay", "backfill"):
            paths = delivery_paths(args.inbox, args.start, args.end)
            if not paths:
                parser.error("No matching delivery manifests")
            as_of = args.as_of or datetime.now(timezone.utc)
            if args.command == "replay":
                results = [run_pipeline(args.workspace, [path], as_of=as_of) for path in paths]
            else:
                results = [run_pipeline(args.workspace, paths, as_of=as_of)]
        else:
            choice = {"target": args.revision} if args.command == "rollback" else {"version": args.version}
            results = [revise_report(args.workspace, actor=args.actor, reason=args.reason, **choice)]
        for result in results:
            print(json.dumps(asdict(result), default=str))
        return int(any(result.status in FAILURE for result in results))
    except (OSError, ValueError, RuntimeError) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    raise SystemExit(main())

