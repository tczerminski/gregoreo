"""gregoreo as its own process, for `python -m bench stack`.

gregoreo replaces a TSDB and a rule engine at once, so the benchmark compares
this whole process with VictoriaMetrics + vmalert. Both get their samples the
same way: the harness POSTs every scrape as remote write to `/api/v1/write`
(or, with `--protocol text`, as Prometheus' text format to
`/api/v1/import/prometheus`), here (gregoreo.infrastructure.http_ingest) and
at VictoriaMetrics alike. Decoding snappy and protobuf in Python is part of
what gregoreo costs, so it is measured, not skipped.

`--ha` turns on HA pairs with the default policy (`HaConfig()`: cluster
label `gregoreo_cluster`, replica label `__replica__`, 30 s failover), what
`bench stack --ha` sends.

On SIGTERM it writes the reference check's FIRING times to --out and exits.
Timestamps are milliseconds, as sent; the checks' for/resolve durations, which
bench.rules gives in scrapes, are scaled to milliseconds to match.
"""

import argparse
import json
import os
import signal
import time

from bench.rules import REFERENCE_CHECK, Rule, make_rules
from bench.workload import Workload
from gregoreo import open_store
from gregoreo.domain.checks import CheckState, NOfMCheck, ThresholdCheck
from gregoreo.domain.ha import HaConfig
from gregoreo.infrastructure.http_ingest import serve


class _Fired:
    def __init__(self) -> None:
        self.fired: list[tuple[int, int, float]] = []  # (series, timestamp ms, wall time)

    def notify(self, notification) -> tuple[()]:
        if notification.check == REFERENCE_CHECK and notification.to_state is CheckState.FIRING:
            series = int(dict(notification.labels.pairs)["series"])
            self.fired.append((series, notification.timestamp, time.time()))
        return ()


def scaled(rule: Rule, ms_per_scrape: int):
    """The rule's check with durations in milliseconds instead of scrapes."""
    check = rule.check
    if isinstance(check, ThresholdCheck):
        return ThresholdCheck(
            check.name,
            rule.matcher,
            threshold=check.threshold,
            for_duration=check.for_duration * ms_per_scrape,
            resolve_for=check.resolve_for * ms_per_scrape,
            max_gap=None if check.max_gap is None else check.max_gap * ms_per_scrape,
            independent_by=check.independent_by,
        )
    if isinstance(check, NOfMCheck):
        return check  # counts samples, not time
    raise TypeError(f"cannot scale {type(check).__name__}")


def _stop(*_) -> None:
    raise SystemExit(0)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--n", type=int, required=True)
    p.add_argument("--k", type=int, required=True, help="0: no checks (storage only)")
    p.add_argument("--duration", type=int, required=True, help="workload scrapes")
    p.add_argument("--scrape", type=int, required=True, help="seconds between scrapes")
    p.add_argument("--seed", type=int, required=True)
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--wal", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--ha", action="store_true", help="HA pairs on, the default policy")
    args = p.parse_args()

    workload = Workload.generate("mixed", args.n, args.duration, args.seed)
    rules = make_rules(workload, args.k) if args.k else []
    notifier = _Fired()
    signal.signal(signal.SIGTERM, _stop)
    try:
        store = open_store(
            os.path.join(args.wal, "wal.bin"),
            [scaled(r, args.scrape * 1000) for r in rules],
            notifier,
            ha=HaConfig() if args.ha else None,
        )
        serve(store, port=args.port)  # closes the store when it returns
    finally:
        with open(args.out, "w") as f:
            json.dump(notifier.fired, f)


if __name__ == "__main__":
    main()
