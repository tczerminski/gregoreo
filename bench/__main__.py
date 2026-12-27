import argparse
import json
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
        "--scraping-cluster",
        action="store_true",
        help="send every scrape from a scraping cluster of two replicas",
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
        "compaction", help="ingest's fsyncs per roll for each segment of a data directory"
    )
    compaction_p.add_argument("data", type=Path, help="a data directory with segments in wal/")
    compaction_p.add_argument(
        "--target",
        type=int,
        action="append",
        help="COL_RECORD_TARGET in bytes, repeatable (default: the format's, 64 KiB)",
    )
    corpus_p = sub.add_parser(
        "corpus", help="real samples in a neutral file, for codec comparisons"
    )
    corpus_sub = corpus_p.add_subparsers(dest="action", required=True)
    collect_p = corpus_sub.add_parser(
        "collect", help="record Prometheus scraping node_exporter, through remote write"
    )
    collect_p.add_argument("--interval", type=int, default=15, help="scrape interval, seconds")
    collect_p.add_argument(
        "--duration", default="17h", help="how long to record: 90s, 3m or 17h (default 17h)"
    )
    collect_p.add_argument("--out", type=Path, required=True, help="the corpus file to write")
    compare_p = corpus_sub.add_parser(
        "compare", help="replay a corpus into gregoreo and VictoriaMetrics and report bytes/sample"
    )
    compare_p.add_argument(
        "corpus", type=Path, help="a corpus file, e.g. bench/corpus/node-15s.jsonl.zst"
    )
    compare_p.add_argument(
        "--target",
        type=int,
        action="append",
        help="samples per series per segment, repeatable (default: 26 64 512 4096)",
    )
    anonymize_p = corpus_sub.add_parser(
        "anonymize", help="write a copy of a corpus without host-identifying labels and times"
    )
    anonymize_p.add_argument("source", metavar="IN", type=Path, help="the corpus to read")
    anonymize_p.add_argument("target", metavar="OUT", type=Path, help="the corpus file to write")
    round_p = corpus_sub.add_parser(
        "round",
        help="write a copy of a corpus with one series rounded to N decimals (a repair; "
        "refuses a value more than 2 ulp from its rounded decimal)",
    )
    round_p.add_argument("source", metavar="IN", type=Path, help="the corpus to read")
    round_p.add_argument("target", metavar="OUT", type=Path, help="the corpus file to write")
    round_p.add_argument("--metric", required=True, help="the series' __name__")
    round_p.add_argument("--decimals", type=int, required=True, help="places after the point")
    checks_p = sub.add_parser(
        "checks-cost", help="what warm-ups, snapshots and restarts cost with many checks, as JSON"
    )

    def _shard(text: str) -> tuple[int, int]:
        count, size = text.split("x")
        return int(count), int(size)

    checks_p.add_argument(
        "--segment-size", type=int, help="of the warm-ups' shard, in bytes (default 64 MiB)"
    )
    checks_p.add_argument("--series", type=int, help="in the full hot tail (default 1000)")
    checks_p.add_argument(
        "--passes",
        type=int,
        nargs="+",
        help="warm-ups on the full hot tail, a row for each number (default: 1 10)",
    )
    checks_p.add_argument(
        "--bundles",
        type=int,
        help="bundles of definitions on a shard with no sample (default 20)",
    )
    checks_p.add_argument("--per-bundle", type=int, help="definitions in a bundle (default 257)")
    checks_p.add_argument(
        "--shards",
        type=_shard,
        nargs="+",
        metavar="COUNTxBYTES",
        help="checks and the size of each one's definition, a snapshot and a restart for each "
        "(default: 100000x250 2048x16384 100000x335)",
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
            STACK_PRESETS[args.preset],
            args.protocol,
            scraping_cluster=args.scraping_cluster,
            segment_size=args.segment_size,
            ttl_ms=args.ttl_ms,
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
    elif args.command == "corpus" and args.action == "compare":
        from bench import corpus_compare
        from bench.corpus import CorpusError

        targets = tuple(args.target or corpus_compare.DEFAULT_TARGETS)
        # Only the ways the inputs can be wrong are caught, and only around
        # `load`: a ValueError from deep inside a replay is a bug and keeps
        # its traceback. CorpusError is a ValueError, listed for the reader.
        try:
            corpus = corpus_compare.load(args.corpus, targets)
        except (OSError, CorpusError, corpus_compare.CompareError) as error:
            parser.error(f"{args.corpus}: {error}")
        result = corpus_compare.compare_corpus(corpus, args.corpus.name, targets)
        print(corpus_compare.write_report(result) / "CORPUS.md")
    elif args.command == "corpus" and args.action == "anonymize":
        from bench.corpus import CorpusError
        from bench.corpus_anonymize import anonymize_file

        try:
            anonymized = anonymize_file(args.source, args.target)
        except (OSError, CorpusError, ValueError) as error:
            parser.error(f"{args.source}: {error}")
        print(f"{args.target}: {len(anonymized.series)} series, {anonymized.samples()} samples")
    elif args.command == "corpus" and args.action == "round":
        from bench.corpus import CorpusError
        from bench.corpus_anonymize import round_file

        try:
            _, changed = round_file(args.source, args.target, args.metric, args.decimals)
        except (OSError, CorpusError, ValueError) as error:
            parser.error(f"{args.source}: {error}")
        print(f"{args.target}: {changed} values of {args.metric} changed")
    elif args.command == "corpus":
        from bench.corpus_collect import collect, parse_duration

        try:
            duration = parse_duration(args.duration)
        except ValueError as error:
            parser.error(str(error))
        corpus = collect(args.out, args.interval, duration)
        gaps, edges = corpus.meta["gaps"], corpus.meta["ragged_edges"]
        assert isinstance(gaps, list)  # as collect writes them
        assert isinstance(edges, list)
        print(
            f"{args.out}: {len(corpus.series)} series, {corpus.samples()} samples, "
            f"{corpus.meta['duplicates']} duplicates, {len(gaps)} gaps, "
            f"{len(edges)} ragged edges"
        )
    elif args.command == "checks-cost":
        from bench import checks_cost

        rows = checks_cost.run(
            args.segment_size or checks_cost.SEGMENT_SIZE,
            args.series or checks_cost.SERIES,
            args.passes or checks_cost.PASSES,
            args.bundles or checks_cost.BUNDLES,
            args.per_bundle or checks_cost.PER_BUNDLE,
            args.shards or checks_cost.SHARDS,
        )
        print(json.dumps(rows, indent=2))
    elif args.command == "validate":
        from bench.validate import validate

        raise SystemExit(0 if validate(args.results) else 1)


if __name__ == "__main__":
    main()
