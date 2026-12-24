"""`ingest` as its own process, for `python -m bench stack`: it listens at `--socket`.

gregoreo replaces a TSDB and a rule engine at once, so the benchmark compares
all of it with VictoriaMetrics + vmalert: this process, which writes the log and
runs the checks, and the `gateway` that bench/stack.py starts beside it, which
takes the HTTP and decodes it. Decoding snappy and protobuf in Python is part of
what gregoreo costs, so it is measured, not skipped.

Why not `python -m gregoreo ingest` itself: the checks come from the workload and
not from a config directory, and the notifier records when each alert fired. The
`gateway` has neither, so it is the real one.

`--scraping-cluster` keeps one replica's samples per scraping cluster, with the
default scrapers' config (`ScrapersConfig()`: cluster label `gregoreo_cluster`,
replica label `__replica__`, 30 s failover), what `bench stack --scraping-cluster`
sends.

On SIGTERM it writes the reference check's FIRING times to --out and exits.
Timestamps are milliseconds, as sent; the checks' for/resolve durations, which
bench.rules gives in scrapes, are scaled to milliseconds to match.
"""

import argparse
import json
import selectors
import signal
import time
from pathlib import Path

from bench.rules import REFERENCE_CHECK, Rule, make_rules
from bench.workload import Workload
from gregoreo.facts.domain.checks import Alert, AlertTransition, Check, Debounce, Duration
from gregoreo.facts.domain.checks.base import Notification
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest import open_store
from gregoreo.ingest.adapters.port.port_server import PortServer, listen
from gregoreo.ingest.application.config import (
    DEFAULT_SEGMENT_SIZE,
    DEFAULT_TTL_MS,
    Config,
    Retention,
)
from gregoreo.ingest.application.store import TimeSeriesStore
from gregoreo.ingest.infrastructure.compactor import Compactor, disk_compactor

# How late a stop may be noticed, and a step of the compaction made, with nothing to do.
_IDLE_WAIT_S = 0.5


class _Fired:
    def __init__(self) -> None:
        self.fired: list[tuple[int, int, float]] = []  # (series, timestamp ms, wall time)

    def notify(self, notification: Notification) -> tuple[()]:
        if (
            isinstance(notification, AlertTransition)
            and notification.check == REFERENCE_CHECK
            and notification.to_state is Alert.State.FIRING
        ):
            series = int(dict(notification.labels.pairs)["series"])
            self.fired.append((series, notification.timestamp, time.time()))
        return ()


def _in_ms(debounce: Debounce | None, ms_per_scrape: int) -> Debounce | None:
    """A debounce given in scrapes, as the milliseconds it takes.

    A sample count is already in scrapes (one sample per series per scrape), so
    only a Duration is scaled.
    """
    if isinstance(debounce, Duration):
        return Duration(debounce.ms * ms_per_scrape)
    return debounce


def scaled(rule: Rule, ms_per_scrape: int) -> Check:
    """The rule's check with durations in milliseconds instead of scrapes."""
    check = rule.check
    return Check(
        check.name,
        rule.matcher,
        threshold=check.threshold,
        debounce=_in_ms(check.debounce, ms_per_scrape),
        resolve_debounce=_in_ms(check.resolve_debounce, ms_per_scrape),
        max_gap=None if check.max_gap is None else check.max_gap * ms_per_scrape,
        independent_by=check.independent_by,
    )


def serve(store: TimeSeriesStore, *, port_server: PortServer, compactor: Compactor) -> None:
    """`ingest`'s loop for the port alone, until SIGTERM: each frame that waits, then one
    step of the compaction. Closes all three.

    A copy of the loop of `ingest`, less its HTTP: a listener that nobody uses, and its
    modules, would count in the memory measured. What the store raises ends the process
    here too, with a traceback, and the run fails.
    """
    stopping = False

    def stop(_number: int, _frame: object) -> None:
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    with selectors.DefaultSelector() as selector:
        port_server.register(selector)
        while not stopping:
            # A build's output is read as it comes, and a `.col` in hand is written
            # without a wait, as `ingest` does both.
            output = compactor.waits_on()
            if output is not None:
                selector.register(output, selectors.EVENT_READ)
            writing = compactor.state is Compactor.State.WRITING
            found = selector.select(0 if writing else _IDLE_WAIT_S)
            if output is not None:
                selector.unregister(output)
            for key, mask in found:
                if key.fileobj is not output:
                    port_server.serve(key, mask)
            compactor.step()
    port_server.close()
    compactor.close()
    store.close()


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--n", type=int, required=True)
    p.add_argument("--k", type=int, required=True, help="0: no checks (storage only)")
    p.add_argument("--duration", type=int, required=True, help="workload scrapes")
    p.add_argument("--scrape", type=int, required=True, help="seconds between scrapes")
    p.add_argument("--seed", type=int, required=True)
    p.add_argument("--socket", required=True, help="the ingest port's path")
    p.add_argument("--wal", required=True)
    p.add_argument("--out", required=True)
    p.add_argument(
        "--scraping-cluster",
        action="store_true",
        help="keep one replica of a scraping cluster (the default scrapers' config)",
    )
    p.add_argument("--segment-size", type=int, default=DEFAULT_SEGMENT_SIZE)
    p.add_argument("--ttl-ms", type=int, default=DEFAULT_TTL_MS)
    args = p.parse_args()

    workload = Workload.generate("mixed", args.n, args.duration, args.seed)
    rules = make_rules(workload, args.k) if args.k else []
    notifier = _Fired()

    try:
        # The one write path, as `ingest` runs it: LogWriter on a DiskMedium in
        # --wal, with the default segment size and TTL unless --segment-size
        # or --ttl-ms say otherwise (timestamps are wall time here, as sent).
        # The bench's own notifier, not Refusing: it records FIRING times,
        # which is what the stack run measures. With the compactor, as
        # `python -m gregoreo ingest` passes it (ADR 0040): the stack compares
        # the whole process with VictoriaMetrics + vmalert, so its
        # build child's CPU and memory, the `.col` syncs and the disk
        # compaction saves are all part of what is measured (ADR 0014,
        # "Compacted segments"). A run too short to close two segments
        # compacts nothing, as production wouldn't either.
        config = Config(
            Retention(args.ttl_ms),
            args.segment_size,
            tuple(scaled(r, args.scrape * 1000) for r in rules),
            ScrapersConfig() if args.scraping_cluster else None,
        )
        with DiskMedium(args.wal, base_of) as medium:
            store = open_store(medium, config, notifier)
            # serve closes the store when it returns, the port and the compactor's child.
            serve(
                store,
                port_server=PortServer(store, listen(Path(args.socket))),
                compactor=disk_compactor(store, args.wal),
            )
    finally:
        with open(args.out, "w") as f:
            json.dump(notifier.fired, f)


if __name__ == "__main__":
    main()
