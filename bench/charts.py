"""`python -m bench charts <results-dir>`: render the charts and SUMMARY.md.

Every chart is written into charts/ as <name>.svg and <name>.png (2x) for
the blog, <name>-dark.svg / .png for its dark mode, and <name>-slide.svg /
.png at 16:9 for slides.

Style: one colour per evaluation model in every chart (push blue, poll
orange; poll intervals are lighter-to-darker steps of the same orange, plus
a distinct marker), titles that state the takeaway, units on every axis,
direct labels instead of legends, no gridlines, and a footer naming the
commit, sync method, Python and machine.
"""

import csv
import json
import textwrap
from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.axes import Axes  # noqa: E402
from matplotlib.figure import Figure  # noqa: E402
from matplotlib.ticker import FuncFormatter, NullFormatter  # noqa: E402

from bench.summary import write_summary  # noqa: E402

type Row = dict[str, Any]
"""A row of results.csv, timeline.csv or meta.json, its numbers parsed."""

POLL_MARKERS = {1: "o", 15: "s", 60: "D"}


@dataclass(frozen=True)
class Theme:
    """Colours of one chart surface. Every chart is drawn once per theme.

    A dark theme is chosen, not flipped: its own steps, validated against its
    own surface with the dataviz palette checker (push vs poll pass CVD and
    normal-vision separation; the orange steps pass as an ordinal ramp). On
    dark, the ramp runs the other way, so a longer interval is still the
    stronger orange.
    """

    suffix: str  # in the file name: latency.svg, latency-dark.svg
    surface: str
    ink: str
    ink_2: str
    rule: str
    grid: str
    band: str  # shaded time ranges (the spike's 30 s)
    push: str
    poll: dict[int, str]  # poll interval -> colour, an ordinal ramp
    beyond: str  # one step past the poll ramp: same family, another setting


LIGHT = Theme(
    "", "#ffffff", "#191919", "#666666", "#b3b3b3", "#eeeeee", "#efefef",
    "#257de0", {1: "#f9a26c", 15: "#f47230", 60: "#a8440f"}, "#6b3a1d",
)  # fmt: skip
# The blog's dark background (hugo-coder's $bg-color-dark), so a chart sits
# in the page rather than on a card.
DARK = Theme(
    "-dark", "#212121", "#e6e6e6", "#a6a6a6", "#5c5c5c", "#333333", "#2c2c2c",
    "#5a9cf0", {1: "#b4561f", 15: "#f47230", 60: "#ffb07f"}, "#ffd2b0",
)  # fmt: skip

# The theme being drawn. Charts read C.ink, C.push, ... at draw time, so one
# drawing function serves both themes. Options were a theme parameter
# threaded through every chart function (a dozen signatures and every helper)
# or matplotlib style sheets (they cover rcParams, not our series colours).
C = SimpleNamespace(**asdict(LIGHT))


def use(theme: Theme) -> None:
    C.__dict__.update(asdict(theme))


def poll_colour(interval: int) -> str:
    colour: str = C.poll.get(interval, C.poll[15])
    return colour


@dataclass(frozen=True)
class Format:
    suffix: str
    size: tuple[float, float]
    dpi: int  # PNG only; SVG is vector
    scale: float  # font scale


BLOG = Format("", (8.0, 5.0), 200, 1.0)  # 1600 x 1000 px: 2x of an 800 px column
SLIDE = Format("-slide", (13.333, 7.5), 144, 1.55)  # 1920 x 1080 px


def load(results: Path) -> tuple[list[Row], list[Row], Row, Row | None]:
    def typed(row: dict[str, str]) -> Row:
        out: Row = {}
        for key, value in row.items():
            if value in ("", None):
                out[key] = None
                continue
            try:
                number = float(value)
                out[key] = int(number) if number.is_integer() and "." not in value else number
            except ValueError:
                out[key] = value
        return out

    with open(results / "results.csv") as f:
        rows = [typed(r) for r in csv.DictReader(f)]
    timeline_path = results / "timeline.csv"
    timeline: list[Row] = []
    if timeline_path.exists():
        with open(timeline_path) as f:
            timeline = [typed(r) for r in csv.DictReader(f)]
    meta: Row = json.loads((results / "meta.json").read_text())
    validate_path = results / "validate.json"
    validation = json.loads(validate_path.read_text()) if validate_path.exists() else None
    return rows, timeline, meta, validation


def select(rows: list[Row], **where: object) -> list[Row]:
    return [r for r in rows if r.get("repeat", 0) == 0 and all(r[k] == v for k, v in where.items())]


def one(rows: list[Row], **where: object) -> Row | None:
    found = select(rows, **where)
    return found[0] if found else None


# ---------------------------------------------------------------- figure frame


def _footer(meta: Mapping[str, Any]) -> str:
    return (
        f"gregoreo {meta['commit']} · {meta['sync_method']} · Python {meta['python']} · "
        f"{meta['cpu']} · {meta['os']} · preset {meta['preset']['name']}"
    )


def _frame(
    fmt: Format,
    title: str,
    subtitle: str,
    meta: Mapping[str, Any],
    note: str | None = None,
    left: float = 0.12,
    right: float = 0.76,
) -> tuple[Figure, Axes]:
    """A figure with a wrapped takeaway title, a subtitle, an optional note and a footer."""
    s = fmt.scale
    width, height = fmt.size
    fig, ax = plt.subplots(figsize=fmt.size)
    fig.patch.set_facecolor(C.surface)
    ax.set_facecolor(C.surface)
    title_pt, sub_pt = 13 * s, 9.5 * s
    title_lines = textwrap.wrap(title, int(width * 72 / (title_pt * 0.62)))
    sub_lines = textwrap.wrap(subtitle, int(width * 72 / (sub_pt * 0.55)))
    y = 1 - 0.25 / height
    fig.text(0.02, y, "\n".join(title_lines), fontsize=title_pt, fontweight="bold",
             color=C.ink, va="top", linespacing=1.15)  # fmt: skip
    y -= len(title_lines) * title_pt * 1.25 / 72 / height + 0.06 / height
    fig.text(0.02, y, "\n".join(sub_lines), fontsize=sub_pt, color=C.ink_2, va="top",
             linespacing=1.25)  # fmt: skip
    y -= len(sub_lines) * sub_pt * 1.35 / 72 / height
    footer_pt, note_pt = 6.5 * s, 7.5 * s
    bottom = 0.12 / height + footer_pt * 1.6 / 72 / height
    fig.text(0.02, 0.12 / height, _footer(meta), fontsize=footer_pt, color=C.ink_2, va="bottom")
    if note:
        note_lines = textwrap.wrap(note, int(width * 72 / (note_pt * 0.55)))
        fig.text(0.02, bottom, "\n".join(note_lines), fontsize=note_pt, color=C.ink_2,
                 va="bottom")  # fmt: skip
        bottom += len(note_lines) * note_pt * 1.35 / 72 / height
    fig.subplots_adjust(
        left=left, right=right, top=y - 0.35 / height, bottom=bottom + 0.75 * s / height
    )
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(C.rule)
    ax.tick_params(colors=C.ink_2, labelsize=9 * s, length=3)
    ax.tick_params(which="minor", length=0)
    for axis in (ax.xaxis, ax.yaxis):
        axis.label.set_color(C.ink)
        axis.label.set_fontsize(10 * s)
    return fig, ax


@dataclass(frozen=True)
class Label:
    """A direct label at the right end of a line: a colour swatch and text in ink."""

    x: float
    y: float
    text: str
    colour: str


def _place(fig: Figure, ax: Axes, fmt: Format, labels: list[Label]) -> None:
    """Draw end-of-line labels, nudged apart vertically so none overlap."""
    if not labels:
        return
    fig.canvas.draw()
    to_px = ax.transData.transform
    px_per_pt = fig.dpi / 72
    gap = 9 * fmt.scale * 1.35 * px_per_pt
    placed = sorted(((to_px((lb.x, lb.y))[1], lb) for lb in labels), key=lambda p: p[0])
    ys = [y for y, _ in placed]
    for i in range(1, len(ys)):
        ys[i] = max(ys[i], ys[i - 1] + gap)
    # Shift the whole stack down if it ran off the top, then re-separate upwards.
    top = ax.bbox.y1 + gap
    overflow = ys[-1] - top
    if overflow > 0:
        ys = [y - overflow for y in ys]
        for i in range(len(ys) - 2, -1, -1):
            ys[i] = min(ys[i], ys[i + 1] - gap)
    for (y0, lb), y in zip(placed, ys, strict=True):
        dy = (y - y0) / px_per_pt
        for text, dx, colour in (("■", 8, lb.colour), (lb.text, 8 + 11 * fmt.scale, C.ink)):
            ax.annotate(text, (lb.x, lb.y), xytext=(dx, dy), color=colour, fontsize=9 * fmt.scale,
                        textcoords="offset points", va="center", annotation_clip=False)  # fmt: skip


def _times(ratio: float) -> str:
    """A ratio for a title: 0.49x, 3.2x, 21x, 103x."""
    return f"{ratio:.2g}x" if ratio < 10 else f"{ratio:,.0f}x"


def _value(
    ax: Axes,
    fmt: Format,
    x: float,
    y: float,
    text: str,
    dy: float = 7,
    ha: str = "center",
    dx: float = 0,
) -> None:
    ax.annotate(
        text,
        (x, y),
        xytext=(dx, dy),
        textcoords="offset points",
        ha=ha,
        va="bottom" if dy >= 0 else "top",
        color=C.ink_2,
        fontsize=8 * fmt.scale,
    )


def _save(fig: Figure, out: Path, name: str, fmt: Format, title: str) -> None:
    for ax in fig.axes:
        ax.xaxis.set_minor_formatter(NullFormatter())
        ax.yaxis.set_minor_formatter(NullFormatter())
    out.mkdir(parents=True, exist_ok=True)
    stem = out / f"{name}{C.suffix}{fmt.suffix}"
    with plt.rc_context({"svg.fonttype": "none", "svg.hashsalt": "gregoreo"}):
        fig.savefig(f"{stem}.svg", metadata={"Title": title, "Date": None}, facecolor=C.surface)
    fig.savefig(f"{stem}.png", dpi=fmt.dpi, metadata={"Title": title}, facecolor=C.surface)
    plt.close(fig)


def _ms(value: float) -> str:
    if value >= 1000:
        return f"{value / 1000:.3g} s"
    if value >= 1:
        return f"{value:.3g} ms"
    return f"{value * 1000:.3g} µs"


def _log_ms_axis(ax: Axes) -> None:
    ax.set_yscale("log")
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: _ms(v)))


# ---------------------------------------------------------------- the charts


def reference_n(rows: list[Row], min_ticks: int = 5) -> int | None:
    """The N whose steady memory run gives every poll interval enough ticks for
    latency and miss statistics (the longest data time wins)."""
    candidates = []
    for r in select(rows, scenario="steady", mode="memory", model="push"):
        polls = select(rows, scenario="steady", mode="memory", model="poll", n=r["n"])
        if polls and min(p["ticks"] for p in polls) >= min_ticks:
            candidates.append((r["duration_s"] * r["n"], r["n"]))
    return max(candidates)[1] if candidates else None


LOWER_BOUND = (
    "Processing times come from a busy loop. A process that sleeps between scrapes runs "
    "slower, so push latency and utilizations far below 1.0 are lower bounds; see validate "
    "in SUMMARY.md."
)


def _marker(ax: Axes, x: float, y: float, colour: str, marker: str = "o", size: float = 8) -> None:
    ax.plot(x, y, marker, color=colour, ms=size, mec=C.surface, mew=1.5, zorder=4)


def chart_latency(rows: list[Row], meta: Row, fmt: Format) -> tuple[Figure, str] | None:
    n = reference_n(rows)
    if n is None:
        return None
    k = min(r["k"] for r in select(rows, scenario="steady", mode="memory", n=n))
    push = one(rows, scenario="steady", mode="memory", n=n, k=k, model="push")
    assert push is not None  # the reference N has its push run
    polls = sorted(
        select(rows, scenario="steady", mode="memory", n=n, k=k, model="poll"),
        key=lambda r: r["interval"],
    )
    slowest = polls[-1]
    title = (
        f"Push fires {_ms(push['latency_p50_ms'])} after the anomalous sample is written; "
        f"polling every {slowest['interval']} s fires {_ms(slowest['latency_p50_ms'])} "
        "after it at the median"
    )
    subtitle = (
        f"Detection latency (data-time delay + processing), median and p99 over the detected "
        f"anomalies; steady scenario, N={n} series, K={k} check, memory mode, "
        f"{push['anomalies']} anomalies"
    )
    fig, ax = _frame(fmt, title, subtitle, meta, LOWER_BOUND)
    xs = [p["interval"] for p in polls]
    labels = []
    for q, style, name in (("p50", "-", "median"), ("p99", "--", "p99")):
        ys = [p[f"latency_{q}_ms"] for p in polls]
        ax.plot(xs, ys, style, color=C.poll[15], lw=2, zorder=2)
        for p, y in zip(polls, ys, strict=True):
            _marker(ax, p["interval"], y, poll_colour(p["interval"]),
                    POLL_MARKERS.get(p["interval"], "o"))  # fmt: skip
            if p is polls[-1]:
                continue
            # Median and p99 within 3x share one label: on a log axis they sit
            # too close for two. Below and to the right of the point, clear of
            # poll's lines rising to the right and of the axis on the left.
            lo, hi = p["latency_p50_ms"], p["latency_p99_ms"]
            if hi < 3 * lo:
                if q == "p50":
                    text = f"median {_ms(lo)}, p99 {_ms(hi)}"
                    _value(ax, fmt, p["interval"], y, text, dy=-1, dx=12, ha="left")
            else:
                _value(ax, fmt, p["interval"], y, _ms(y), dy=8 if q == "p99" else -9)
        labels.append(Label(xs[-1], ys[-1], f"poll, {name}: {_ms(ys[-1])}", C.poll[15]))
        push_y = push[f"latency_{q}_ms"]
        ax.axhline(push_y, color=C.push, lw=2, ls=style, zorder=2)
        labels.append(Label(xs[-1], push_y, f"push, {name}: {_ms(push_y)}", C.push))
    ax.set_xscale("log")
    ax.set_xticks(xs, [f"{x} s" for x in xs])
    ax.minorticks_off()
    ax.set_xlabel("poll interval (log scale)")
    _log_ms_axis(ax)
    ax.set_ylabel("detection latency (log scale)")
    ax.set_xlim(xs[0] * 0.7, xs[-1] * 1.3)
    _place(fig, ax, fmt, labels)
    return fig, title


def chart_cost(rows: list[Row], meta: Row, fmt: Format) -> tuple[Figure, str] | None:
    ks = sorted({r["k"] for r in select(rows, scenario="steady", mode="memory")})
    ns = sorted({r["n"] for r in select(rows, scenario="steady", mode="memory")})
    complete = [
        n
        for n in ns
        if {r["k"] for r in select(rows, scenario="steady", mode="memory", n=n)} == set(ks)
    ]
    if not complete or len(ks) < 2:
        return None
    n = complete[-1]
    sel = select(rows, scenario="steady", mode="memory", n=n)
    push = sorted([r for r in sel if r["model"] == "push"], key=lambda r: r["k"])
    intervals = sorted({r["interval"] for r in sel if r["model"] == "poll"})
    top = push[-1]
    poll_top = {r["interval"]: r for r in sel if r["model"] == "poll" and r["k"] == top["k"]}
    fast, slow = poll_top[intervals[0]], poll_top[intervals[-1]]
    title = (
        f"Push evaluates every sample: at K={top['k']} it costs "
        f"{top['eval_us_per_sample']:.3g} µs per sample, "
        f"{top['eval_us_per_sample'] / slow['eval_us_per_sample']:.0f}x a {intervals[-1]} s "
        f"poll and {_times(top['eval_us_per_sample'] / fast['eval_us_per_sample'])} a "
        f"{intervals[0]} s poll"
    )
    subtitle = (
        f"Check evaluation wall time per ingested sample; steady scenario, N={n:,}, memory "
        "mode. Push: append time minus the same appends without checks. Poll: tick time, "
        "including its indexed query."
    )
    fig, ax = _frame(fmt, title, subtitle, meta)
    labels = []
    xs = [r["k"] for r in push]
    ys = [r["eval_us_per_sample"] for r in push]
    ax.plot(xs, ys, "-", color=C.push, lw=2, zorder=3)
    for x, y in zip(xs, ys, strict=True):
        _marker(ax, x, y, C.push)
    labels.append(Label(xs[-1], ys[-1], f"push: {ys[-1]:.3g} µs", C.push))
    for interval in intervals:
        pr = sorted(
            [r for r in sel if r["model"] == "poll" and r["interval"] == interval],
            key=lambda r: r["k"],
        )
        px, py = [r["k"] for r in pr], [r["eval_us_per_sample"] for r in pr]
        colour = poll_colour(interval)
        ax.plot(px, py, "-", color=colour, lw=2, zorder=3)
        for x, y in zip(px, py, strict=True):
            _marker(ax, x, y, colour, POLL_MARKERS.get(interval, "o"))
        labels.append(Label(px[-1], py[-1], f"poll every {interval} s: {py[-1]:.3g} µs", colour))
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xticks(xs, [str(x) for x in xs])
    ax.minorticks_off()
    ax.set_xlim(xs[0] / 1.4, xs[-1] * 1.4)
    ax.set_xlabel("checks K, each matching every series (log scale)")
    ax.set_ylabel("evaluation cost per sample (log scale)")
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g} µs"))
    _place(fig, ax, fmt, labels)
    return fig, title


def chart_utilization(rows: list[Row], meta: Row, fmt: Format) -> tuple[Figure, str] | None:
    sel = select(rows, scenario="steady", mode="memory")
    if not sel:
        return None
    k = max(r["k"] for r in sel)
    sel = [r for r in sel if r["k"] == k]
    ns = sorted({r["n"] for r in sel})
    push = sorted([r for r in sel if r["model"] == "push"], key=lambda r: r["n"])
    intervals = sorted({r["interval"] for r in sel if r["model"] == "poll"})
    wal_rows = select(rows, scenario="steady", mode="wal", model="push")
    wal = min(wal_rows, key=lambda r: r["k"]) if wal_rows else None
    top = push[-1]
    u = top["utilization"]
    poll_fast = next(
        (r for r in sel if r["model"] == "poll" and r["n"] == top["n"] and r["interval"] == 1),
        None,
    )
    title = f"At N={top['n']:,} and K={k}, push needs {u:.2f} busy s per second of data"
    if u >= 0.8:
        title += ": at the real-time limit"
    if poll_fast:
        title += f" (polling every second: {poll_fast['utilization']:.2f})"
    if wal:
        title += f"; a WAL syncing every sample needs {wal['utilization']:.2f} at only N={wal['n']}"
    subtitle = (
        "Utilization: processing wall time (writes + evaluation) per second of data time; "
        f"steady scenario, K={k} checks, memory mode unless marked. At 1.0 the system falls "
        "behind real time."
    )
    fig, ax = _frame(fmt, title, subtitle, meta, LOWER_BOUND)
    labels = []
    xs, ys = [r["n"] for r in push], [r["utilization"] for r in push]
    ax.plot(xs, ys, "-", color=C.push, lw=2, zorder=3)
    for x, y in zip(xs, ys, strict=True):
        _marker(ax, x, y, C.push)
    labels.append(Label(xs[-1], ys[-1], f"push: {ys[-1]:.2f}", C.push))
    for interval in intervals:
        pr = sorted(
            [r for r in sel if r["model"] == "poll" and r["interval"] == interval],
            key=lambda r: r["n"],
        )
        colour = poll_colour(interval)
        px, py = [r["n"] for r in pr], [r["utilization"] for r in pr]
        ax.plot(px, py, "-", color=colour, lw=2, zorder=3)
        for x, y in zip(px, py, strict=True):
            _marker(ax, x, y, colour, POLL_MARKERS.get(interval, "o"))
        labels.append(Label(px[-1], py[-1], f"poll every {interval} s: {py[-1]:.2f}", colour))
    if wal:
        ax.plot(
            wal["n"], wal["utilization"], "o", ms=10, mfc=C.surface, mec=C.push, mew=2, zorder=4
        )
        ax.annotate(
            f"push + WAL, sync per sample, K={wal['k']}: {wal['utilization']:.2g}",
            (wal["n"], wal["utilization"]), xytext=(10, 0), textcoords="offset points",
            va="center", color=C.ink, fontsize=8.5 * fmt.scale,
        )  # fmt: skip
    ax.axhline(1.0, color=C.ink, lw=1.2, ls=(0, (4, 3)), zorder=1)
    ax.annotate(
        "1.0: cannot keep up in real time", (xs[0], 1.0), xytext=(0, 5),
        textcoords="offset points", color=C.ink, fontsize=8.5 * fmt.scale, va="bottom",
    )  # fmt: skip
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xticks(ns, [f"{n:,}" for n in ns])
    ax.minorticks_off()
    ax.set_xlim(ns[0] / 1.5, ns[-1] * 1.5)
    ax.set_xlabel("series N (log scale)")
    ax.set_ylabel("utilization, busy s per data s (log scale)")
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))
    values = [r["utilization"] for r in sel] + ([wal["utilization"]] if wal else [])
    ax.set_ylim(min(values) / 2, max(2.0, max(values) * 2))
    _place(fig, ax, fmt, labels)
    return fig, title


def _timeline_config(timeline: list[Row], scenario: str) -> tuple[int, int, list[Row]] | None:
    sel = [t for t in timeline if t["scenario"] == scenario and t["mode"] == "memory"]
    if not sel:
        return None
    ns = sorted({t["n"] for t in sel})
    n = 1000 if 1000 in ns else ns[-1]
    ks = sorted({t["k"] for t in sel if t["n"] == n})
    k = 10 if 10 in ks else ks[-1]
    return n, k, [t for t in sel if t["n"] == n and t["k"] == k]


def chart_timeline(
    rows: list[Row], timeline: list[Row], meta: Row, fmt: Format, scenario: str
) -> tuple[Figure, str] | None:
    config = _timeline_config(timeline, scenario)
    if config is None:
        return None
    n, k, sel = config
    push = sorted([t for t in sel if t["model"] == "push"], key=lambda t: t["t"])
    intervals = sorted({t["interval"] for t in sel if t["model"] == "poll"})
    interval = 15 if 15 in intervals else intervals[0]
    poll = sorted(
        [t for t in sel if t["model"] == "poll" and t["interval"] == interval],
        key=lambda t: t["t"],
    )
    at = {t["t"]: t for t in push}
    poll_at = {t["t"]: t for t in poll}
    run = one(rows, scenario=scenario, mode="memory", n=n, k=k, model="push")
    assert run is not None  # a timeline is written by its run
    duration = run["duration_s"]
    highlights = []
    if scenario == "spike":
        start = duration // 3
        create = poll_at[start]["write_ms"] / 1000  # no-check writes: series creation
        with_checks = at[start]["utilization"]
        what = f"{n * 9:,} new series appear at t={start} s and stay for 30 s"
        title = (
            f"A spike is expensive because of new series, not checks: creating {n * 9:,} "
            f"series takes {create:.2g} busy s without any checks, {with_checks:.2g} s with "
            f"push's K={k}"
        )
        highlights = [(at[start], C.push)]
    else:
        start = duration // 2 + 7
        baseline = sorted(t["utilization"] for t in push if t["t"] not in (0, start))
        push_base = baseline[len(baseline) // 2]
        what = f"half of the {n:,} series cross the threshold at t={start} s"
        title = (
            f"A storm of {n // 2:,} alerts at once barely registers: push's second goes from "
            f"{push_base:.2g} to {at[start]['utilization']:.2g} busy s"
        )
        highlights = [(at[start], C.push)]
    subtitle = (
        f"Utilization in each second of data time (writes + evaluation); N={n:,}, K={k}, "
        f"memory mode; {what}. Push only: in-process poll's ticks say nothing about a "
        "real rule engine's cost (see the stack benchmark)."
    )
    fig, ax = _frame(fmt, title, subtitle, meta)
    ax.plot([t["t"] for t in push], [t["utilization"] for t in push], color=C.push, lw=1.6,
            zorder=3)  # fmt: skip
    if scenario == "spike":
        ax.axvspan(start, start + 30, color=C.band, zorder=0, lw=0)
        label = "spike: 10x the series"
    else:
        ax.axvline(start, color=C.rule, lw=1, zorder=0)
        label = "storm starts"
    ax.annotate(label, (start, 1), xycoords=("data", "axes fraction"), xytext=(4, -2),
                textcoords="offset points", va="top", color=C.ink_2,
                fontsize=8.5 * fmt.scale)  # fmt: skip
    for point, colour in highlights:
        _marker(ax, point["t"], point["utilization"], colour, size=7)
    last = push[-1]["t"]
    values = [t["utilization"] for t in push if t["utilization"] > 0]
    if max(values) / min(values) > 50:
        ax.set_yscale("log")
        ax.set_ylabel("utilization in that second (log scale)")
    else:
        ax.set_ylim(0, max(values) * 1.1)
        ax.set_ylabel("utilization in that second")
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))
    ax.set_xlabel("data time (s)")
    ax.set_xlim(0, last)
    _place(fig, ax, fmt, [
        Label(last, push[-1]["utilization"], "push", C.push),
    ])  # fmt: skip
    return fig, title


def chart_missed(rows: list[Row], meta: Row, fmt: Format) -> tuple[Figure, str] | None:
    n = reference_n(rows)
    if n is None:
        return None
    k = min(r["k"] for r in select(rows, scenario="steady", mode="memory", n=n))
    push = one(rows, scenario="steady", mode="memory", n=n, k=k, model="push")
    assert push is not None  # the reference N has its push run
    polls = sorted(
        select(rows, scenario="steady", mode="memory", n=n, k=k, model="poll"),
        key=lambda r: r["interval"],
    )
    by = {p["interval"]: json.loads(p["by_duration"]) for p in polls}
    durations = sorted({int(d) for b in by.values() for d in b})
    worst = polls[-1]
    short = [by[worst["interval"]][str(d)] for d in durations if d < worst["interval"]]
    unseen, merged, total = (sum(c[i] for c in short) for i in range(3))
    title = (
        f"Polling every {worst['interval']} s never fires for {(unseen + merged) / total:.0%} "
        f"of the anomalies shorter than {worst['interval']} s: {unseen / total:.0%} fall "
        f"between ticks, {merged / total:.0%} merge into an alert still on from an earlier "
        f"one. Push missed {push['missed']} of {push['anomalies']}."
    )
    subtitle = (
        f"Anomalies that never produced a FIRING, by anomaly length; steady scenario, N={n}, "
        f"K={k}, memory mode. Solid: no tick fell inside the anomaly. Hatched: a tick saw it, "
        "but the alert was still firing from an earlier anomaly of that series. Short lines: "
        "expected share between ticks, 1 − length / interval."
    )
    fig, ax = _frame(fmt, title, subtitle, meta)
    width = 0.8 / len(polls)
    for i, p in enumerate(polls):
        colour = poll_colour(p["interval"])
        for j, d in enumerate(durations):
            unseen_d, merged_d, total_d = by[p["interval"]].get(str(d), [0, 0, 0])
            if not total_d:
                continue
            x = j + (i - (len(polls) - 1) / 2) * width
            a, b = unseen_d / total_d, merged_d / total_d
            ax.bar(x, a, width=width - 0.03, color=colour, zorder=2)
            if b:
                ax.bar(x, b, bottom=a, width=width - 0.03, color=C.surface, edgecolor=colour,
                       hatch="///", lw=1.2, zorder=2)  # fmt: skip
            expected = max(0.0, 1 - d / p["interval"])
            if expected > 0:
                ax.plot([x - width / 2.3, x + width / 2.3], [expected] * 2, color=C.ink, lw=1.5,
                        zorder=3)  # fmt: skip
            _value(ax, fmt, x, a + b, f"{a + b:.0%}", dy=3)
    counts = {d: by[polls[0]["interval"]][str(d)][2] for d in durations}
    ax.set_xticks(range(len(durations)), [f"{d} s\n({counts[d]})" for d in durations])
    ax.set_xlabel("anomaly length (number of anomalies)")
    ax.set_ylabel("anomalies that never fired")
    ax.set_ylim(0, 1.08)
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:.0%}"))
    ax.set_xlim(-0.6, len(durations) - 0.4)
    right = len(durations) - 0.4
    _place(fig, ax, fmt, [
        Label(right, 0.9 - 0.12 * i, f"poll every {p['interval']} s", poll_colour(p["interval"]))
        for i, p in enumerate(polls)
    ])  # fmt: skip
    return fig, title


def chart_mixed(rows: list[Row], meta: Row, fmt: Format) -> tuple[Figure, str] | None:
    sel = select(rows, scenario="mixed", mode="memory")
    if not sel:
        return None
    n = max(r["n"] for r in sel)
    sel = [r for r in sel if r["n"] == n]
    push = sorted([r for r in sel if r["model"] == "push"], key=lambda r: r["k"])
    if len(push) < 2:
        return None
    # In-process poll is left out on purpose: its cost here is a function
    # call into the same process, not a rule engine querying a TSDB over HTTP;
    # what polling really costs is measured by `python -m bench stack`.
    top = push[-1]
    title = (
        f"With {top['k']:,} varied checks a series matches {top['checks_per_series']:.2g} "
        f"of them, so push pays {top['eval_us_per_sample']:.3g} µs per sample for "
        f"{top['k']:,} checks"
    )
    subtitle = (
        f"Check evaluation wall time per ingested sample with a mixed, selective rule set; "
        f"N={n:,}, memory mode. Dashed: push with K identical checks that all match every "
        "series (steady scenario), where available."
    )
    fig, ax = _frame(fmt, title, subtitle, meta)
    labels = []
    xs, ys = [r["k"] for r in push], [r["eval_us_per_sample"] for r in push]
    ax.plot(xs, ys, "-", color=C.push, lw=2, zorder=3)
    for r in push:
        _marker(ax, r["k"], r["eval_us_per_sample"], C.push)
    labels.append(Label(xs[-1], ys[-1], f"push: {ys[-1]:.3g} µs", C.push))
    worst = sorted(
        select(rows, scenario="steady", mode="memory", n=n, model="push"), key=lambda r: r["k"]
    )
    if len(worst) >= 2:
        ax.plot([r["k"] for r in worst], [r["eval_us_per_sample"] for r in worst], "--",
                color=C.push, lw=1.5, zorder=2)  # fmt: skip
        ax.annotate(
            "push, every check matches\nevery series (steady)",
            (worst[-1]["k"], worst[-1]["eval_us_per_sample"]), xytext=(-6, 6),
            textcoords="offset points", ha="right", va="bottom", color=C.ink_2,
            fontsize=8 * fmt.scale,
        )  # fmt: skip
    ks = sorted({r["k"] for r in push} | {r["k"] for r in worst})
    ax.set_xscale("log")
    ax.set_yscale("log")
    matches = {r["k"]: r["checks_per_series"] for r in push}
    ax.set_xticks(
        ks, [f"{k:,}\n({matches[k]:.2g} match)" if k in matches else f"{k:,}" for k in ks]
    )
    ax.minorticks_off()
    ax.set_xlim(ks[0] / 1.4, ks[-1] * 1.4)
    ax.set_xlabel("checks K in the rule set (log scale; checks a series matches, on average)")
    ax.set_ylabel("evaluation cost per sample (log scale)")
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g} µs"))
    _place(fig, ax, fmt, labels)
    return fig, title


def chart_wal(rows: list[Row], meta: Row, fmt: Format) -> tuple[Figure, str] | None:
    wal_rows = select(rows, scenario="steady", mode="wal")
    if not wal_rows:
        return None
    n = min(r["n"] for r in wal_rows)
    k = min(r["k"] for r in wal_rows)
    bars = []
    for mode in ("wal", "memory"):
        for model, name, colour in (("push", f"push, K={k}", C.push),
                                    ("poll", "no checks (poll's writes)", C.poll[15])):  # fmt: skip
            r = one(rows, scenario="steady", mode=mode, n=n, k=k, model=model)
            if r:
                sync = r["sync_ms"] / r["samples"]  # ms per sample
                total = r["write_us_per_sample"] / 1000
                bars.append((f"{mode}: {name}", sync, total - sync, colour))
    wal_push = bars[0]
    memory_push = next((b for b in bars if b[0].startswith("memory: push")), bars[-1])
    title = (
        f"A WAL append is {wal_push[1] / (wal_push[1] + wal_push[2]):.0%} waiting for the disk: "
        f"{_ms(wal_push[1])} of {_ms(wal_push[1] + wal_push[2])} per sample is the sync "
        f"({meta['sync_method']}); in memory the whole append takes "
        f"{_ms(memory_push[1] + memory_push[2])}"
    )
    subtitle = (
        f"Append wall time per sample, split into sync and everything else (encoding, "
        f"registry, checks, delivery); steady scenario, N={n}. Sync includes the Delivered "
        "record appended after a transition is delivered."
    )
    fig, ax = _frame(fmt, title, subtitle, meta, left=0.27, right=0.97)
    ys = list(range(len(bars)))[::-1]
    for y, (_, sync, rest, colour) in zip(ys, bars, strict=True):
        ax.barh(y, rest, height=0.55, color=colour, zorder=2)
        if sync > 0:
            ax.barh(y, sync, left=rest, height=0.55, color=C.surface, edgecolor=colour,
                    hatch="///", lw=1.5, zorder=2)  # fmt: skip
            text = f"{_ms(sync + rest)}\n= sync {_ms(sync)} + rest {_ms(rest)}"
        else:
            text = f"{_ms(rest)}: too small to see at this scale"
        ax.annotate(text, (sync + rest, y), xytext=(6, 0), textcoords="offset points",
                    va="center", color=C.ink, fontsize=8.5 * fmt.scale)  # fmt: skip
    ax.set_yticks(ys, [b[0] for b in bars])
    ax.tick_params(axis="y", length=0)
    ax.set_xlabel("append wall time per sample (ms)")
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g} ms"))
    ax.set_xlim(0, max(b[1] + b[2] for b in bars) * 1.75)  # room for the labels
    ax.set_ylim(-0.6, len(bars) - 0.4)
    return fig, title


def chart_group_commit(rows: list[Row], meta: Row, fmt: Format) -> tuple[Figure, str] | None:
    batch = sorted(
        select(rows, scenario="steady", mode="wal-batch", model="push", k=1), key=lambda r: r["n"]
    )
    if len(batch) < 2:
        return None
    memory = sorted(
        select(rows, scenario="steady", mode="memory", model="push", k=1), key=lambda r: r["n"]
    )
    single = one(rows, scenario="steady", mode="wal", model="push", k=1)
    first, last = batch[0], batch[-1]

    def per_sample(r: Row) -> float:
        ms: float = r["write_us_per_sample"] / 1000
        return ms

    title = "Syncing once per scrape"
    if single:
        title += (
            f" cuts a WAL append from {_ms(per_sample(single))} to {_ms(per_sample(first))} "
            f"per sample at N={first['n']:,}"
        )
    title += (
        f" and {_ms(per_sample(last))} at N={last['n']:,}; push then fires "
        f"{_ms(last['latency_p50_ms'])} after the sample, once its scrape is on disk"
    )
    subtitle = (
        f"Append wall time per sample (encoding, sync, registry, K=1 check, delivery); steady "
        f"scenario, push. Group commit: one append_batch per scrape, so one sync per scrape "
        f"(a scrape over 64 KiB is split into several synced records). "
        f"Sync: {meta['sync_method']}."
    )
    fig, ax = _frame(fmt, title, subtitle, meta)
    labels = []
    xs, ys = [r["n"] for r in batch], [per_sample(r) for r in batch]
    ax.plot(xs, ys, "-", color=C.push, lw=2, zorder=3)
    for x, y in zip(xs, ys, strict=True):
        _marker(ax, x, y, C.push)
    labels.append(Label(xs[-1], ys[-1], f"WAL, sync per scrape: {_ms(ys[-1])}", C.push))
    if memory:
        mx, my = [r["n"] for r in memory], [per_sample(r) for r in memory]
        ax.plot(mx, my, "--", color=C.ink_2, lw=1.5, zorder=2)
        labels.append(Label(mx[-1], my[-1], f"memory, no sync: {_ms(my[-1])}", C.ink_2))
    if single:
        y = per_sample(single)
        ax.plot(single["n"], y, "o", ms=10, mfc=C.surface, mec=C.push, mew=2, zorder=4)
        ax.annotate(
            f"WAL, sync per sample: {_ms(y)}", (single["n"], y), xytext=(10, 0),
            textcoords="offset points", va="center", color=C.ink, fontsize=8.5 * fmt.scale,
        )  # fmt: skip
    ns = sorted({r["n"] for r in batch + memory})
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xticks(ns, [f"{n:,}" for n in ns])
    ax.minorticks_off()
    ax.set_xlim(ns[0] / 1.5, ns[-1] * 1.5)
    ax.set_xlabel("series N, samples per scrape (log scale)")
    ax.set_ylabel("append wall time per sample (log scale)")
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: _ms(v)))
    _place(fig, ax, fmt, labels)
    return fig, title


# Light for the blog and slides, dark for the blog only: slides are shown on
# a projector in a light deck.
THEMED = ((LIGHT, BLOG), (LIGHT, SLIDE), (DARK, BLOG))


def render(results: Path) -> list[tuple[str, str]]:
    """Render every chart the data supports; write SUMMARY.md. Returns (name, title)."""
    rows, timeline, meta, validation = load(results)
    out = results / "charts"
    charts: list[tuple[str, Callable[..., Any]]] = [
        ("latency", lambda fmt: chart_latency(rows, meta, fmt)),
        ("mixed", lambda fmt: chart_mixed(rows, meta, fmt)),
        # "cost" and "utilization" compared push with an in-process poll; that
        # poll is only a model of *when* a poller looks (latency, misses), not
        # of what it costs, so those charts are gone (see bench/stack.py).
        ("timeline-spike", lambda fmt: chart_timeline(rows, timeline, meta, fmt, "spike")),
        ("timeline-storm", lambda fmt: chart_timeline(rows, timeline, meta, fmt, "storm")),
        ("missed", lambda fmt: chart_missed(rows, meta, fmt)),
        ("wal", lambda fmt: chart_wal(rows, meta, fmt)),
        ("group-commit", lambda fmt: chart_group_commit(rows, meta, fmt)),
    ]
    rendered: list[tuple[str, str]] = []
    for name, draw in charts:
        title = None
        for theme, fmt in THEMED:
            use(theme)
            drawn = draw(fmt)
            if drawn is None:
                break
            fig, title = drawn
            _save(fig, out, name, fmt, title)
        use(LIGHT)
        if title is None:
            print(f"  {name}: not enough data in this run, skipped")
        else:
            print(f"  {name}: {title}")
            rendered.append((name, title))
    write_summary(results, rows, meta, validation, rendered)
    print(f"charts in {out}, summary in {results / 'SUMMARY.md'}")
    return rendered
