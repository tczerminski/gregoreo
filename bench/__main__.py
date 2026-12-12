import argparse
from pathlib import Path

from bench.presets import PRESETS


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m bench", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    run_p = sub.add_parser("run", help="run a preset and write bench/results/<timestamp>/")
    run_p.add_argument("--preset", choices=sorted(PRESETS), default="quick")
    run_p.add_argument("--no-charts", action="store_true", help="skip rendering charts")
    charts_p = sub.add_parser("charts", help="render charts and SUMMARY.md for a results dir")
    charts_p.add_argument("results", type=Path)
    validate_p = sub.add_parser("validate", help="check the virtual clock against real time")
    validate_p.add_argument(
        "results", type=Path, nargs="?", help="results dir to save validate.json into"
    )
    stack_p = sub.add_parser(
        "stack", help="alerting cost: gregoreo vs VictoriaMetrics + vmalert, real processes"
    )
    stack_p.add_argument("--preset", choices=("quick", "full"), default="quick")
    stack_p.add_argument(
        "--protocol",
        choices=("remote_write", "text"),
        default="remote_write",
        help="how both stacks are fed: remote write (default) or the text format",
    )
    stack_p.add_argument(
        "--ha", action="store_true", help="send every scrape from an HA pair of two replicas"
    )
    stack_p.add_argument(
        "--segment-size",
        type=int,
        help="gregoreo's segment size in bytes (default 64 MiB); small makes it roll",
    )
    stack_p.add_argument(
        "--ttl-ms", type=int, help="gregoreo's retention TTL in ms (default 15 days)"
    )
    stack_report_p = sub.add_parser("stack-report", help="charts and STACK.md for a stack run")
    stack_report_p.add_argument("results", type=Path)
    publish_p = sub.add_parser(
        "publish", help="copy a run's SVG charts and report to docs/bench/ for the README"
    )
    publish_p.add_argument("results", type=Path)
    compaction_p = sub.add_parser(
        "compaction", help="the writer's fsyncs per roll for each segment of a data directory"
    )
    compaction_p.add_argument("data", type=Path, help="a data directory with segments in wal/")
    compaction_p.add_argument(
        "--target",
        type=int,
        action="append",
        help="COL_RECORD_TARGET in bytes, repeatable (default: the format's, 64 KiB)",
    )
    args = parser.parse_args()

    if args.command == "run":
        from bench.run import run

        out = run(PRESETS[args.preset])
        if not args.no_charts:
            from bench.charts import render

            render(out)
    elif args.command == "charts":
        from bench.charts import render

        render(args.results)
    elif args.command == "stack":
        from bench.stack import STACK_PRESETS, run_stack
        from bench.stack_report import render as render_stack

        out = run_stack(
            STACK_PRESETS[args.preset], args.protocol, args.ha, args.segment_size, args.ttl_ms
        )
        render_stack(out)
    elif args.command == "stack-report":
        from bench.stack_report import render as render_stack

        render_stack(args.results)
    elif args.command == "publish":
        from bench.publish import DOCS, publish

        # A stack run's directory starts with "stack-"; the README links both under fixed paths.
        kind = "stack" if args.results.name.startswith("stack-") else "push-poll"
        for path in publish(args.results, DOCS / kind):
            print(path)
    elif args.command == "compaction":
        from bench.compaction import DEFAULT_TARGETS
        from bench.compaction import run as run_compaction

        run_compaction(args.data, tuple(args.target or DEFAULT_TARGETS))
    elif args.command == "validate":
        from bench.validate import validate

        raise SystemExit(0 if validate(args.results) else 1)


if __name__ == "__main__":
    main()
