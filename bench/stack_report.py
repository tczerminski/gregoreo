"""Charts and STACK.md for a `python -m bench stack` results dir.

gregoreo replaces a TSDB *and* a rule engine, so every number is first a
whole stack's: gregoreo's `ingest` + `gateway` against VictoriaMetrics + vmalert
together. Storage alone (K=0) is shown next to it, so a total can be read as
storing + alerting; the alerting part alone (with - without) is in the table.

CPU and memory are two charts, not one with two axes: different units, and
neither is the other's context. Latency is a dot plot on a log axis: the
setups differ by three orders of magnitude, and bars on a log scale would
start at an arbitrary value.
"""

import csv
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

from matplotlib.axes import Axes
from matplotlib.figure import Figure
from matplotlib.ticker import FuncFormatter

from bench.charts import LIGHT, THEMED, C, Format, Row, draw_marker, frame, save, use

# Colours come from the active theme (bench/charts.py), read at draw time:
# VictoriaMetrics alone is the faintest step of vmalert's orange (the same
# family, without it), and the tuned vmalert one step past the ramp.
#
# Each system's processes, of which a run has some. `gregoreo` is that of a run from before
# the gateway, when `ingest` took the HTTP itself.
PROCS = {"gregoreo": ("gregoreo", "ingest", "gateway"), "vm": ("vm", "vmalert")}


def load(results: Path) -> tuple[list[Row], Row]:
    rows: list[Row] = []
    with open(results / "stack.csv") as f:
        for row in csv.DictReader(f):
            for key, value in row.items():
                if value in ("", None):
                    row[key] = None
                elif key in ("system", "protocol"):
                    continue
                elif value in ("True", "False"):
                    row[key] = value == "True"
                else:
                    try:
                        row[key] = int(value)
                    except ValueError:
                        row[key] = float(value)
            rows.append(row)
    meta = json.loads((results / "meta.json").read_text())
    meta["sync_method"] = f"VictoriaMetrics {meta['victoriametrics']}"
    meta["preset"] = {"name": f"stack {meta['preset']}"}
    return rows, meta


def _setup(r: Row) -> str:
    if r["system"] == "gregoreo":
        return "gregoreo"
    if not r["k"]:
        return "VictoriaMetrics alone"
    tuned = ", latency offset 1 s" if r["tuned"] else ""
    return f"VictoriaMetrics + vmalert every {r['interval']} s{tuned}"


def stacks(rows: list[Row]) -> list[Row]:
    """One row per run: the whole stack's CPU (cores), RSS and disk (MiB), and its alerting part."""
    totals = []
    for r in rows:
        procs = [p for p in PROCS[r["system"]] if r.get(f"{p}_cpu") is not None]
        totals.append(
            {
                "setup": _setup(r),
                "system": r["system"],
                "n": r["n"],
                "k": r["k"],
                "interval": r["interval"],
                "tuned": r["tuned"],
                "cpu": sum(r[f"{p}_cpu"] for p in procs),
                "rss_mib": sum(r[f"{p}_rss_mib"] for p in procs),
                "parts": {p: (r[f"{p}_cpu"], r[f"{p}_rss_mib"]) for p in procs},
                "disk_mib": r.get("disk_mib"),
                "anomalies": r.get("anomalies"),
                "detected": r.get("detected"),
                "latency_p50_s": r.get("latency_p50_s"),
                "latency_p99_s": r.get("latency_p99_s"),
            }
        )
    base = {(t["system"], t["n"]): t for t in totals if t["k"] == 0}
    for t in totals:
        b = base.get((t["system"], t["n"]))
        t["alerting_cpu"] = t["cpu"] - b["cpu"] if b and t["k"] else None
        t["alerting_rss_mib"] = t["rss_mib"] - b["rss_mib"] if b and t["k"] else None
    return totals


def _short(t: Row) -> str:
    """A label short enough to sit next to a bar or a dot."""
    if t["system"] == "gregoreo":
        return "gregoreo"
    if not t["k"]:
        return "VM alone"
    return f"VM + vmalert {t['interval']} s" + (", offset 1 s" if t["tuned"] else "")


def _colour(t: Row) -> str:
    # Declared here: C is a namespace, so its colours are Any.
    colour: str = (
        C.push
        if t["system"] == "gregoreo"
        else C.poll[1]
        if not t["k"]
        else C.beyond
        if t["tuned"]
        else C.poll.get(t["interval"], C.poll[60])
    )
    return colour


def _cores(v: float) -> str:
    return f"{v * 1000:.3g} millicores" if abs(v) < 1 else f"{v:.3g} cores"


def _order(t: Row) -> tuple[Any, ...]:
    return (t["system"] != "gregoreo", t["k"] > 0, t["interval"] or 0, t["tuned"])


def _bars(
    totals: list[Row],
    key: str,
    unit: Callable[[float], str],
    title: str,
    subtitle: str,
    meta: Row,
    fmt: Format,
) -> tuple[Figure, Axes]:
    """Horizontal bars, one group per (N, K), one bar per stack; tuned runs left out."""
    totals = [t for t in totals if not t["tuned"]]
    groups = sorted({(t["n"], t["k"]) for t in totals})
    fig, ax = frame(fmt, title, subtitle, meta, left=0.2, right=0.95)
    per_group = max(sum(1 for t in totals if (t["n"], t["k"]) == g) for g in groups)
    height = 0.8 / per_group
    biggest = max(t[key] for t in totals)
    for gi, g in enumerate(groups):
        members = sorted((t for t in totals if (t["n"], t["k"]) == g), key=_order)
        for si, t in enumerate(members):
            y = gi + (si - (len(members) - 1) / 2) * height
            ax.barh(y, t[key], height=height - 0.04, color=_colour(t), zorder=3)
            # Each bar names its stack: a legend would repeat gregoreo for
            # K=0 and K>0, and had nowhere to go without covering bars or text.
            ax.annotate(
                f"{_short(t)}: {unit(t[key])}", (t[key], y), xytext=(4, 0),
                textcoords="offset points", va="center", ha="left", color=C.ink_2,
                fontsize=7.5 * fmt.scale,
            )  # fmt: skip
    ax.set_yticks(
        range(len(groups)),
        [f"N={n:,}\n{'storage only' if not k else f'K={k} checks'}" for n, k in groups],
    )
    ax.invert_yaxis()
    ax.set_xlim(0, biggest * 1.55)
    ax.axvline(0, color=C.rule, lw=1, zorder=2)
    ax.grid(axis="x", color=C.grid, zorder=0)
    return fig, ax


def _headline(totals: list[Row]) -> tuple[Row, Row]:
    """The largest N with checks: gregoreo and the fastest-evaluating vmalert at the same K."""
    g = max(
        (t for t in totals if t["system"] == "gregoreo" and t["k"]), key=lambda t: (t["n"], t["k"])
    )
    same = (g["n"], g["k"])
    vms = [
        t for t in totals
        if t["system"] == "vm" and t["k"] and not t["tuned"] and (t["n"], t["k"]) == same
    ]  # fmt: skip
    return g, min(vms, key=lambda t: t["interval"])


def chart_cpu(totals: list[Row], meta: Row, fmt: Format) -> tuple[Figure, str] | None:
    if not any(t["k"] for t in totals):
        return None
    g, vm = _headline(totals)
    title = (
        f"With N={g['n']:,} series and K={g['k']} checks, gregoreo uses "
        f"{_cores(g['cpu'])} of CPU; VictoriaMetrics + vmalert every {vm['interval']} s use "
        f"{_cores(vm['cpu'])}"
    )
    # The input follows meta.json, as `_input_path` words it in the report: a run from
    # before remote write has no `protocol` and was fed the text format.
    fed = "text format" if meta.get("protocol", "text") == "text" else "remote write"
    subtitle = (
        "CPU (user + system) of every process of the stack, from the OS, over the run. Both "
        f"receive the same scrapes over HTTP (Prometheus {fed}); mixed workload, one "
        f"scrape every {meta['scrape_s']} s, real time. 'storage only': no checks / no vmalert."
    )
    fig, ax = _bars(totals, "cpu", _cores, title, subtitle, meta, fmt)
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v * 1000:g}"))
    ax.set_xlabel("CPU of the whole stack (millicores: 1/1000 of a core)")
    return fig, title


def chart_rss(totals: list[Row], meta: Row, fmt: Format) -> tuple[Figure, str] | None:
    if not any(t["k"] for t in totals):
        return None
    g, vm = _headline(totals)
    title = (
        f"With N={g['n']:,} and K={g['k']}, gregoreo holds {g['rss_mib']:.3g} MiB in memory; "
        f"VictoriaMetrics + vmalert every {vm['interval']} s hold {vm['rss_mib']:.3g} MiB"
    )
    subtitle = (
        "Median resident memory (RSS) over the run, summed over the stack's processes. "
        "gregoreo's registry holds the hot tail (the newest closed segment and the active "
        "one) in memory; VictoriaMetrics keeps samples on disk, compressed, and caches."
    )
    fig, ax = _bars(totals, "rss_mib", lambda v: f"{v:.3g} MiB", title, subtitle, meta, fmt)
    ax.set_xlabel("memory of the whole stack (MiB)")
    return fig, title


def chart_latency(totals: list[Row], meta: Row, fmt: Format) -> tuple[Figure, str] | None:
    sel = [t for t in totals if t["latency_p50_s"] is not None]
    if not sel:
        return None
    tuned = [t for t in sel if t["tuned"]]
    n, k = max((t["n"], t["k"]) for t in (tuned or sel))
    sel = sorted([t for t in sel if (t["n"], t["k"]) == (n, k)], key=lambda t: t["latency_p50_s"])
    g = next(t for t in sel if t["system"] == "gregoreo")
    slow = sel[-1]
    title = (
        f"gregoreo alerts {_s(g['latency_p50_s'])} after the anomalous sample is due; "
        f"{slow['setup']} alert {_s(slow['latency_p50_s'])} after it (medians)"
    )
    subtitle = (
        f"Detection latency of the reference rule (global threshold, no `for`), N={n:,}, "
        f"K={k}: from the sample's due time, through HTTP ingestion, to the decision "
        "in the log (gregoreo) or the alert reaching an Alertmanager stand-in (vmalert). "
        "Dot: median; line: to p99."
    )
    fig, ax = frame(fmt, title, subtitle, meta, left=0.27, right=0.95)
    for y, t in enumerate(sel):
        colour = _colour(t)
        ax.plot([t["latency_p50_s"], t["latency_p99_s"]], [y, y], color=colour, lw=2, zorder=3)
        draw_marker(ax, t["latency_p50_s"], y, colour)
        missed = t["anomalies"] - t["detected"]
        note = f", missed {missed} of {t['anomalies']}" if missed else ""
        ax.annotate(
            f"{_s(t['latency_p50_s'])}{note}", (t["latency_p99_s"], y), xytext=(6, 0),
            textcoords="offset points", va="center", color=C.ink_2, fontsize=8.5 * fmt.scale,
        )  # fmt: skip
    ax.set_yticks(range(len(sel)), [_short(t) for t in sel])
    ax.invert_yaxis()
    ax.set_xscale("log")
    ax.set_xlim(min(t["latency_p50_s"] for t in sel) / 3, max(t["latency_p99_s"] for t in sel) * 60)
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: _s(v)))
    ax.set_xlabel("detection latency (log scale)")
    ax.grid(axis="x", color=C.grid, zorder=0)
    return fig, title


def _s(v: float) -> str:
    if v < 1:
        return f"{v * 1000:.3g} ms"
    return f"{v:.3g} s" if v < 100 else f"{v:,.0f} s"  # never "1e+03 s"


def _m(v: float | None) -> str:
    return "-" if v is None else f"{v * 1000:.3g}"


def _input_path(meta: Row) -> str:
    """How both stacks were fed. Runs from before remote write have no `protocol`: text."""
    if meta.get("protocol", "text") == "text":
        how = "as Prometheus' text format to `/api/v1/import/prometheus`"
    else:
        how = (
            "as Prometheus remote write (snappy, at most "
            f"{meta['samples_per_request']:,} samples per request) to `/api/v1/write`"
        )
    return how + (", by a scraping cluster of two replicas" if meta.get("scraping_cluster") else "")


def write_report(
    results: Path, totals: list[Row], meta: Row, rendered: list[tuple[str, str]]
) -> None:
    lines = [
        "# gregoreo vs VictoriaMetrics + vmalert: the whole stack",
        "",
        f"Preset `{meta['preset']['name']}`, gregoreo `{meta['commit']}`, "
        f"VictoriaMetrics {meta['victoriametrics']}, Python {meta['python']}, {meta['cpu']}, "
        f"{meta['os']}. Mixed workload, one scrape every {meta['scrape_s']} s sent to both "
        f"stacks {_input_path(meta)}, {meta['workload_ticks']} scrapes with anomalies and a "
        "quiet tail; "
        f"CPU and RSS read after a {meta['warmup_s']} s warm-up.",
        "",
        "| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) "
        "| alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |",
        "|---|---|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for t in sorted(totals, key=lambda t: (t["n"], t["k"], *_order(t))):
        multi = len(t["parts"]) > 1
        cpu_parts = " + ".join(f"{p} {c * 1000:.3g}" for p, (c, _) in t["parts"].items())
        rss_parts = " + ".join(f"{p} {m:.4g}" for p, (_, m) in t["parts"].items())
        lat50 = _s(t["latency_p50_s"]) if t["latency_p50_s"] is not None else "-"
        lat99 = _s(t["latency_p99_s"]) if t["latency_p99_s"] is not None else "-"
        found = f"{t['detected']}/{t['anomalies']}" if t["anomalies"] else "-"
        alerting_rss = "-" if t["alerting_rss_mib"] is None else f"{t['alerting_rss_mib']:.3g}"
        lines.append(
            f"| {t['setup']} | {t['n']:,} | {t['k']} | {t['cpu'] * 1000:.3g} | "
            f"{cpu_parts if multi else ''} | {t['rss_mib']:.4g} | {rss_parts if multi else ''} | "
            f"{t['disk_mib']} | {_m(t['alerting_cpu'])} | {alerting_rss} | {found} | "
            f"{lat50} | {lat99} |"
        )
    lines += [
        "",
        "*Alerting* = the same stack with checks / vmalert minus without (K=0): the part "
        "of the total that alerting adds. Values near zero, negative ones included, are "
        "within the noise of two separate runs.",
        "",
        "## Caveats",
        "",
        "- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. "
        "Storage alone (K=0) is mostly that difference: decoding the requests and "
        "appending in Python against Go. A faster language would shrink gregoreo's side, "
        "not the other.",
        "- **gregoreo holds the hot tail in memory** (the registry: the newest closed "
        "segment and the active one, plus each series' newest sample; ADR 0042), so the "
        "samples it holds are bounded by the segment size, not the TTL; VictoriaMetrics "
        "keeps samples on disk, compressed.",
        "- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, "
        "VictoriaMetrics' storage compressed.",
        "- **vmalert defaults.** VictoriaMetrics hides samples newer than "
        "`-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the "
        "past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.",
        "- **One machine, loopback only.** A real deployment puts a network, and often more "
        "hops (vmselect, a load balancer), between vmalert and the data.",
        "- **gregoreo's endpoint** answers after the checks have run (one request at a "
        "time); VictoriaMetrics answers once the samples are buffered.",
    ]
    if any("gateway" in t["parts"] for t in totals):
        lines.append(
            "- **gregoreo is two processes**, and every figure covers both: `ingest` writes the "
            "log and runs the checks, `gateway` takes the HTTP, decodes it and reports the "
            "samples to `ingest`. Two Python interpreters are two in memory. A run from before "
            "the gateway was one process, so the two do not compare."
        )
    if meta.get("scraping_cluster"):
        lines.append(
            "- **Scraping cluster.** Both replicas send every sample. gregoreo writes the "
            "leader's and drops the other's before the WAL (ADR 0034); VictoriaMetrics drops "
            "the replica label on ingestion and stores both copies, deduplicated to one sample "
            "per scrape interval (`-dedup.minScrapeInterval`) when parts merge and on query."
        )
    if rendered:
        lines += ["", "## Charts", ""]
        lines += [f"- `charts/{name}.svg`: {title}" for name, title in rendered]
    (results / "STACK.md").write_text("\n".join(lines) + "\n")


def render(results: Path) -> None:
    rows, meta = load(results)
    totals = stacks(rows)
    out = results / "charts"
    rendered: list[tuple[str, str]] = []
    for name, draw in (
        ("stack-cpu", chart_cpu),
        ("stack-memory", chart_rss),
        ("stack-latency", chart_latency),
    ):
        title = None
        for theme, fmt in THEMED:
            use(theme)
            drawn = draw(totals, meta, fmt)
            if drawn is None:
                break
            fig, title = drawn
            save(fig, out, name, fmt, title)
        use(LIGHT)
        if title:
            print(f"  {name}: {title}")
            rendered.append((name, title))
    write_report(results, totals, meta, rendered)
    print(f"charts in {out}, report in {results / 'STACK.md'}")
