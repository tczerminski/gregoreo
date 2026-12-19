"""SUMMARY.md: the key numbers, the caps, the noise and the caveats, next to the charts."""

from collections.abc import Mapping
from pathlib import Path
from typing import Any


def _f(value: object, digits: int = 3) -> str:
    if value is None:
        return "–"
    if isinstance(value, float):
        return f"{value:.{digits}g}"
    return str(value)


def _ms(value: float | None) -> str:
    if value is None:
        return "–"
    if value >= 1000:
        return f"{value / 1000:.3g} s"
    if value >= 1:
        return f"{value:.3g} ms"
    return f"{value * 1000:.3g} µs"


def _main(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [r for r in rows if r["repeat"] == 0]


def _key_table(rows: list[dict[str, Any]]) -> list[str]:
    out = [
        "| scenario | mode | N | K | model | interval | ticks | anomalies | missed | "
        "of which merged | latency p50 | latency p99 | utilization | peak 1 s | eval µs/sample |",
        "|---|---|--:|--:|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|",
    ]
    order = {"steady": 0, "spike": 1, "storm": 2, "mixed": 3}
    for r in sorted(
        _main(rows),
        key=lambda r: (order[r["scenario"]], r["mode"], r["n"], r["k"], r["model"] != "push",
                       r["interval"]),
    ):  # fmt: skip
        interval = "–" if r["model"] == "push" else f"{r['interval']} s"
        missed = f"{r['missed']} ({r['missed'] / r['anomalies']:.0%})" if r["anomalies"] else "–"
        out.append(
            f"| {r['scenario']} | {r['mode']} | {r['n']:,} | {r['k']} | {r['model']} | "
            f"{interval} | {r['ticks']} | {r['anomalies']} | {missed} | {r['merged']} | "
            f"{_ms(r['latency_p50_ms'])} | {_ms(r['latency_p99_ms'])} | "
            f"{_f(r['utilization'])} | {_f(r['peak_utilization_1s'])} | "
            f"{_f(r['eval_us_per_sample'])} |"
        )
    return out


def _noise(rows: list[dict[str, Any]]) -> list[str]:
    groups: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
    for r in rows:
        key = (r["scenario"], r["mode"], r["n"], r["k"], r["model"], r["interval"])
        groups.setdefault(key, []).append(r)
    repeated = {k: v for k, v in groups.items() if len(v) > 1}
    if not repeated:
        return ["No configuration was repeated, so run-to-run noise is unknown."]
    out = [
        "One configuration runs several times. Spread = (max − min) / mean over the runs.",
        "",
        "| configuration | runs | write µs/sample | spread | eval µs/sample | spread | "
        "utilization | spread |",
        "|---|--:|--:|--:|--:|--:|--:|--:|",
    ]
    findings = []
    for (scenario, mode, n, k, model, interval), runs in sorted(repeated.items()):
        cells = []
        for column in ("write_us_per_sample", "eval_us_per_sample", "utilization"):
            values = [r[column] for r in runs if r[column] is not None]
            if not values:
                cells += ["–", "–"]
                continue
            mean = sum(values) / len(values)
            spread = (max(values) - min(values)) / mean if mean else 0.0
            cells += [f"{mean:.3g}", f"{spread:.0%}"]
            if column == "eval_us_per_sample" and model == "push":
                findings.append((k, mean, max(values) - min(values)))
        name = f"{scenario} {mode} N={n:,} K={k} {model}" + (
            f" every {interval} s" if model == "poll" else ""
        )
        out.append(f"| {name} | {len(runs)} | " + " | ".join(cells) + " |")
    for k, mean, spread in findings:
        verdict = "larger than" if mean > 3 * spread else "NOT clearly larger than"
        out += [
            "",
            f"Push evaluation cost at K={k} is {mean:.3g} µs per sample with a run-to-run range "
            f"of {spread:.2g} µs: the effect is {verdict} the noise (threshold: 3x the range).",
        ]
    return out


def _caveats(
    rows: list[dict[str, Any]], meta: Mapping[str, Any], validation: Mapping[str, Any] | None
) -> list[str]:
    main = _main(rows)
    out = []

    if validation:
        push, poll = validation["push"], validation["poll"]
        slow_push = push["real_processing_median_ms"] / push["virtual_processing_median_ms"]
        slow_poll = poll["real_processing_median_ms"] / poll["virtual_processing_median_ms"]
        out.append(
            f"- **Virtual clock vs real time ({'PASS' if validation['pass'] else 'FAIL'}).** "
            f"`validate` ran N={validation['config']['n']}, K={validation['config']['k']} in "
            f"real time: the same anomalies were detected, and the worst per-anomaly latency "
            f"difference was {push['worst_diff_ms']} ms for push and {poll['worst_diff_ms']} ms "
            f"for poll (tolerance {validation['tolerance_ms']} ms). But processing itself was "
            f"{slow_push:.1f}x (push, per scrape) and {slow_poll:.1f}x (poll, per tick) slower "
            "in real time than in the busy loop: a process that sleeps between scrapes runs on "
            "a slower, colder CPU. So push's microsecond latencies and utilizations far below "
            "1.0 are lower bounds; in real time push detection took "
            f"{push['median_diff_ms']} ms more at the median, mostly waking up "
            f"({push['median_late_wake_ms']} ms) and the scrape's earlier appends."
        )
    else:
        out.append(
            "- **Virtual clock not validated in this run.** Run "
            "`uv run python -m bench validate <this dir>` and re-render: it measures how far "
            "real-time latency is from the virtual one."
        )

    polls_main = [r for r in main if r["model"] == "poll"]
    merged = sum(r["merged"] for r in polls_main)
    if merged:
        out.append(
            "- **Missed = unseen + merged.** An anomaly is missed when it never produced a "
            "FIRING. *Unseen*: no tick fell inside it. *Merged*: a tick saw it, but the alert "
            "was still firing from an earlier anomaly of the same series, because no tick saw "
            f"the series recover in between ({merged} across poll runs). An operator would "
            "see an alert during a merged anomaly, but one raised for something else."
        )
    out.append(
        "- **Push latency excludes the rest of the scrape.** As specified, push processing is "
        "the wall time of the one append that fired. Appends of the same scrape that ran "
        "before it are in `queue_p50_ms` / `queue_p99_ms` in results.csv."
    )

    polls = [r for r in main if r["model"] == "poll" and r["eval_ms"]]
    if polls:
        share = sum(r["query_ms"] for r in polls) / sum(r["eval_ms"] for r in polls)
        out.append(
            f"- **Poll's query.** `TimeSeriesStore.latest` answers from an inverted label "
            f"index (the intersection of each matcher pair's series); over all poll runs it is "
            f"{share:.0%} of evaluation time. Each check queries on its own, as a rule in a "
            "rule group does, and there is no query cache across checks."
        )

    spikes = [r for r in main if r["scenario"] == "spike"]
    if spikes:
        worst = max(spikes, key=lambda r: r["peak_utilization_1s"])
        out.append(
            "- **The spike measures series creation.** `SeriesRegistry.record` picks a new "
            "series id with `max()` over all ids, which is O(N) per new series, so the spike's "
            f"first second costs up to {worst['peak_utilization_1s']:.3g} busy s "
            f"({worst['mode']}, N={worst['n']:,}) for push and poll alike. That is a store "
            "cost, not a check cost; it was not changed here."
        )
        out.append(
            "- **Poll keeps evaluating series that stopped.** After the spike, its extra "
            "series have no new samples, but their last sample is still the latest at or "
            "before each tick, so poll evaluates them; Prometheus would mark them stale after "
            "5 minutes. No spike series has an anomaly, so no decision changes."
        )

    mixed = [r for r in main if r["scenario"] == "mixed" and r["model"] == "push"]
    if mixed:
        top = max(mixed, key=lambda r: (r["k"], r["n"]))
        out.append(
            "- **Mixed checks are one synthetic rule set.** Most select one job and metric, "
            "a few a whole metric, a handful every series (see `bench/rules.py`); at "
            f"K={top['k']} a series matches {top['checks_per_series']:.3g} checks on average. "
            "Push routes a sample only to the checks that select its series (decided once, "
            "when the series is defined), so it pays per matching check per sample; poll "
            "pays per matching series per tick. A real rule set may be more or less "
            "selective."
        )

    if any(r["mode"] in ("wal", "wal-batch") for r in main):
        out.append(
            "- **No evaluation cost per sample in WAL modes.** Push's evaluation cost is a "
            "difference of two write times; run-to-run variation of the syncs dwarfs it, so "
            "it is left empty."
        )
    if any(r["mode"] == "wal-batch" for r in main):
        out.append(
            "- **Group commit trades latency for syncs.** In `wal-batch` each scrape is one "
            "`append_batch`: one sync per scrape (a scrape over 64 KiB is split into several "
            "records, each synced), and checks see a sample only once its batch is durable. "
            "Push latency and processing there are the whole batch's wall time, so they grow "
            "with N, unlike in the other modes, where they are one append's. Poll's latency, "
            "as specified, is tick time minus anomaly start plus the tick's cost: it does not "
            "count writing the scrape that made the sample visible, so next to group commit "
            "it is the more flattering of the two."
        )

    few = sorted({(r["mode"], r["n"], r["interval"], r["ticks"]) for r in main
                  if r["model"] == "poll" and r["ticks"] < 5})  # fmt: skip
    if few:
        cases = ", ".join(f"{m} N={n:,} every {i} s: {t} tick(s)" for m, n, i, t in few)
        out.append(
            "- **Short runs have few ticks.** Data time shrinks with N, so some polls tick "
            f"only a few times ({cases}). Their utilization is a fair average; their latency "
            "and miss statistics are not, and the latency and miss charts use the N with "
            "the longest run instead."
        )

    storms = sorted({(r["mode"], r["n"], r["duration_s"]) for r in main
                     if r["scenario"] == "storm"})  # fmt: skip
    intervals = sorted({r["interval"] for r in main if r["model"] == "poll"})
    if storms:
        phases = "; ".join(
            f"{mode} N={n:,}: t={d // 2 + 7} s, "
            + ", ".join(f"{(d // 2 + 7) % i} s after a {i} s tick" for i in intervals if i > 1)
            for mode, n, d in storms
        )
        out.append(
            "- **Storm phase.** The storm starts at half the run plus 7 s, off the ticks on "
            f"purpose ({phases}). Starting on a tick would be poll's best case, just before "
            "one its worst; this is one arbitrary phase, and the storm rows' poll latency "
            "depends on it."
        )
    out += [
        "- **One run per configuration.** Except the repeated configuration in Noise, every "
        "number is a single run; read small differences against the noise table.",
        "- **Push and poll pay different write costs.** Poll's write pass has no checks; each "
        "poll interval is a separate evaluator over that same pass, timed on its own, and its "
        "utilization is the shared write time plus its own evaluation time.",
    ]
    return out


def write_summary(
    results: Path,
    rows: list[dict[str, Any]],
    meta: Mapping[str, Any],
    validation: Mapping[str, Any] | None,
    charts: list[tuple[str, str]],
) -> None:
    preset = meta["preset"]
    lines = [
        "# gregoreo benchmark: checks in the write path (push) vs polling (poll)",
        "",
        f"- commit `{meta['commit']}`, SYNC_METHOD `{meta['sync_method']}`, "
        f"Python {meta['python']} ({meta['python_implementation']})",
        f"- {meta['cpu']}, {meta['cpu_count']} CPUs, {meta['os']}",
        f"- preset `{preset['name']}`, seed {meta['seed']}, started {meta['started_utc']}, "
        f"ran {meta['runtime_s']} s",
        "",
        "Data time is virtual: the workload advances a simulated clock and nothing sleeps. "
        "Latency is data-time delay plus measured processing wall time; utilization is "
        "processing wall time per second of data time (above 1.0 the system cannot keep up "
        "in real time). Both models run the same `Check` (no debounce) over the "
        "same seeded data; `tests/test_bench.py` checks that polling at the scrape interval "
        "makes exactly push's decisions.",
        "",
        "**Poll here is a model of when a poller looks, not of what it costs.** It runs in "
        "the same process and queries the store with a function call: no rule engine "
        "process, no HTTP, no query parsing or serialization, no TSDB work. Use it for "
        "latency and misses; the cost of real polling (VictoriaMetrics + vmalert as their "
        "own processes) is measured by `python -m bench stack`, see STACK.md there.",
        "",
        "## Charts",
        "",
    ]
    for name, title in charts:
        lines += [f"### {title}", "", f"![{title}](charts/{name}.svg)", ""]
    lines += ["## Caveats: read before quoting a number", ""]
    lines += _caveats(rows, meta, validation)
    lines += ["", "## Caps", ""]
    lines += [f"- {cap}" for cap in preset["caps"]]
    if meta["skipped"]:
        lines += ["", f"Skipped by the caps ({len(meta['skipped'])}): "
                  + ", ".join(f"`{s}`" for s in meta["skipped"]) + "."]  # fmt: skip
    lines += ["", "## Noise", ""] + _noise(rows)
    lines += ["", "## All configurations", ""] + _key_table(rows)
    lines += [
        "",
        "Columns are described in `bench/run.py`; every row is in results.csv, per-second "
        "data for spike and storm in timeline.csv.",
        "",
    ]
    (results / "SUMMARY.md").write_text("\n".join(lines))
