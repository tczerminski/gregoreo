"""The alert page: an alert's episode as of the LSN it was rendered at,
answering "why did it happen, and who knows?" (docs/adr/0045, the status
board). Its state as badges, its cards (alert_cards.py), a chart fitted to
the episode (`fitted`) in a wide and a phone layout, its time strip, the
series phase machine around each edge as a marble diagram (marbles.py), and its
episode timeline beside its versions' definitions.

Why a module of its own, apart from pages.py's check page: the two pages
share only their parts (page_parts.py, alert_cards.py), and together they
outgrew the module limit (about 600 lines). The alert page is the one
that draws charts and strips, so the cut is there; pages.py keeps the
check page, and `episode_page` and the chart sizes are imported from
here.
"""

from collections.abc import Collection, Mapping, Sequence

from gregoreo.query.application.alert_cards import (
    episode_badges,
    episode_timeline,
    opening_threshold,
    status,
    versions,
    who_knows,
    why,
)
from gregoreo.query.application.chart import ChartAnswer, Point
from gregoreo.query.application.definitions import interpreted
from gregoreo.query.application.evidence import EvidenceAnswer
from gregoreo.query.application.fact_text import title, words
from gregoreo.query.application.fragments import stream_url
from gregoreo.query.application.marbles import Decision, diagrams
from gregoreo.query.application.page_parts import (
    BARE,
    Assets,
    alert_href,
    as_of_header,
    badge,
    check_href,
    document,
    group_text,
    path,
    screen_text,
    time_html,
)
from gregoreo.query.application.placing import place_at, placed, version_changes
from gregoreo.query.application.strips import episode_strip, version_spans
from gregoreo.query.application.svg import chart_svg, defs, esc

CHART_WIDTH = 800
CHART_HEIGHT = 220
PHONE_WIDTH = 343
"""The phone layout's chart width: a 375 px screen less the body's padding.
Drawn at its own width, its 11-unit text is 11 px on that screen; the wide
chart scaled down to it would be 5 px."""
PHONE_HEIGHT = 180


# The alert page.


def fitted(
    evidence: EvidenceAnswer, chart: ChartAnswer, newest: int | None = None
) -> tuple[int, int]:
    """The chart's window, fitted to the episode: [start, end) of data time.

    The chart answer (chart.py) reaches minutes back and to the newest
    sample, so a five-second episode would be a sliver of a ten-minute
    picture. Fitted: the episode's length D (to its closing, or to the
    newest sample while open), a lead-in back to where the wait began (the
    last sample at or below the threshold) and at least D/2 and a second,
    and a tail of D/2 (a second at least) past the closing; an open
    episode's ends at the newest sample the log holds (`newest`; the
    answer's end, which may reach past it, when not given). Never past the
    answer's own window. An episode closed in wall time (a definition, a
    removal, a drop) keeps the answer's window, which reaches the closing's place.
    """
    opened, closed = evidence["opened"]["at"], evidence["closed"]
    if closed is not None and closed["clock"] != "data":
        return chart["start"], chart["end"]
    now = chart["end"] - 1 if newest is None else newest
    until = now if closed is None else closed["at"]
    lasted = until - opened
    threshold = opening_threshold(evidence)
    waits = [
        t
        for t, v in chart["points"]
        if t < opened and isinstance(v, int | float) and threshold is not None and v <= threshold
    ]
    lead = max([lasted // 2, 1_000] + [opened - t for t in waits[-1:]])
    end = now + 1 if closed is None else min(until + max(lasted // 2, 1_000), chart["end"])
    return max(opened - lead, chart["start"]), end


def episode_page(
    evidence: EvidenceAnswer,
    chart: ChartAnswer,
    assets: Assets = BARE,
    *,
    decisions: Mapping[int, Decision] = {},
    unsent: Collection[int],
    newest: int | None = None,
    lead: Sequence[Point] = (),
    places: Mapping[int, int] = {},
    stream: str | None = None,
) -> str:
    """An alert's episode: why it fired, who knows, what happened to it.

    By keyword, as `query` gives them: `decisions`, its series' other
    decisions by LSN (marbles.py's `decisions_of`), for the diagram's
    neighbours; `unsent`, the LSNs of the alert's decisions that were not sent
    (`LiveShard.AlertPage`), its other episodes' too, each marked so;
    `newest`, the newest sample time the log holds, where an
    open episode's chart ends (left out: the chart answer's own end, which
    may reach past the log's newest sample, `fitted`); `lead`, the series'
    samples before the chart's window (chart.py's `lead_window`), where a
    diagram's wait may begin. Left out, a diagram that needs them is not
    drawn (marbles.py, the honesty guard). `places`: where the group's samples put the
    wall-time facts (placing.py, `sample_places`). `stream`: the stream position
    (an event id) as of the evidence, from which an open episode's page
    listens for newer facts; left out, it opens no stream.

    The newer facts indicator: the page is the evidence as of one LSN, and
    an open episode goes on. Its page listens to the status page's stream
    (`/events`) from where it was rendered, and the script (static/shard.js)
    shows "newer facts · reload", a link to the page itself, once a delta
    names a fact of its episode (`data-fact-check` its check, and
    `data-fact-group` its group key, or none for a fact of every episode
    of the check). Nothing on the page is swapped live: every card stays
    as of the LSN the header names, and a reader reloads for a newer one.
    Options were patching the page's cards live (a second kind of delta,
    rendered per page and per follower) or no sign at all (an open page
    goes stale without a word). A closed episode's facts are all in: its
    page opens no stream."""

    def _changed_inside() -> bool:
        """Whether a definition changed the episode's version inside [start, end): the
        only case its strip draws a version lane. Two definitions known is not
        enough (one may be the identity before the window)."""
        return any(start <= t < end for t, _ in version_changes(evidence, facts))

    def _strips() -> str:
        """The time strip under each layout of the chart, on its plot's edges: the
        wide one under the wide chart, the phone's (its text 11 px on a phone)
        under the phone's."""
        versions = _changed_inside()
        # The hatches once, in an SVG of their own that both layouts use: each
        # strip writing its own gave the page every hatch's id twice, and one
        # layout's is `display: none`, where a browser may not resolve a pattern.
        wide, narrow = (
            episode_strip(
                evidence,
                start,
                end,
                w,
                versions=versions,
                ident=ident,
                hatches=False,
                places=places,
            )
            for w, ident in ((CHART_WIDTH, "strip-wide"), (PHONE_WIDTH, "strip-narrow"))
        )
        # No legend: each segment and each event icon names itself, in its own
        # title (its tooltip and its accessible name). A legend under the strip
        # said again what those titles say, and pushed the page down by two
        # rows; the cost: an icon's meaning is read by pointing at it.
        return (
            f'<section id="strip"><svg class="hatches" width="0" height="0" aria-hidden="true">'
            f'{defs()}</svg><div class="wide">{wide}</div>'
            f'<div class="narrow">{narrow}</div></section>'
        )

    def _charts() -> str:
        """The chart twice, laid out for a wide screen and for a phone (shard.css
        shows one): one picture scaled to a phone has unreadable text."""
        window: ChartAnswer = {
            **chart,
            "start": start,
            "end": end,
            "points": [p for p in chart["points"] if start <= p[0] < end],
        }
        thresholds, markers, readouts, shade = _chart_marks()

        def _drawn(width: int, height: int, ident: str) -> str:
            return chart_svg(
                window,
                width,
                height,
                ident=ident,
                thresholds=thresholds,
                markers=markers,
                decisions=readouts,
                shade=shade,
                open_end=evidence["closed"] is None,
            )

        wide = _drawn(CHART_WIDTH, CHART_HEIGHT, "chart-wide")
        narrow = _drawn(PHONE_WIDTH, PHONE_HEIGHT, "chart-narrow")
        # The axis' zone, once, under both layouts: on the last tick's label a
        # phone's axis has no room for " UTC+01:00" (static/zone.js says it in
        # the zone chosen, at the chart's start: a chart spans minutes).
        return (
            f'<section id="chart"><div class="wide">{wide}</div>'
            f'<div class="narrow">{narrow}</div>'
            f'<p class="sub">time axis in <span data-zone-at="{start}">UTC</span></p></section>'
        )

    def _chart_marks() -> tuple[
        list[tuple[int, int, float, str]],
        list[tuple[int, float, str, str]],
        dict[int, str],
        tuple[int, int],
    ]:
        """The chart's threshold lines (per version band, when its definition
        is recorded and interpreted), its decision dots (inputs with a finite value) and, by
        each dot's time, what the readout's label says of its decision."""
        thresholds: list[tuple[int, int, float, str]] = []
        for band in version_spans(evidence, facts, end, places):
            entry = evidence["definitions"].get(band.kind)
            definition = interpreted(None if entry is None else entry["definition"])
            if definition is not None:
                value = definition["threshold"]
                thresholds.append((band.start, band.end, value, f"{band.kind}: threshold {value}"))
        decided = [
            (s, row)
            for _, row in facts
            if row["kind"] == "transition"
            for s in row["inputs"]
            if isinstance(s["value"], int | float)
        ]
        markers = [
            (s["timestamp"], float(s["value"]), row["to"], f"{title(row)} · {words(row)}")
            for s, row in decided
        ]
        # The label's decision line: the transition, its fact and its cause, as
        # the fact's own row says them (an arrow drawn, not typed).
        readouts = {
            s["timestamp"]: f"{row['from']} → {row['to']} ({row['cause']}) · LSN {row['lsn']}"
            for s, row in decided
        }
        closed = evidence["closed"]
        until = end if closed is None else place_at(closed["lsn"], facts, places)
        return thresholds, markers, readouts, (evidence["opened"]["at"], until)

    href = alert_href(evidence["check"], evidence["group_key"], evidence["opened"]["lsn"])
    # The path is the heading: status, the check, the group, then the h1,
    # which names the episode by its opening and its state. The check is
    # named once above the chart, as a crumb, and the opening's time once,
    # in the h1 (there is no since card to say it again). A check that
    # groups nothing has one group, no labels: its crumb, "(one group)",
    # took a phone's whole line to say nothing, so there is none.
    opened = evidence["opened"]
    group = (
        [
            f'<span class="group" title="{esc(evidence["identity"])}">'
            f"{esc(screen_text(group_text(evidence['group'])))}</span>"
        ]
        if evidence["group"]
        else []
    )
    # A quarantine holding the episode now is its check's state (the check
    # axis), so its marker stands by the check's crumb, not beside the
    # alert's state in the h1: an alert is ok or firing, nothing else.
    held = evidence["quarantined_since"]
    under = held is not None and held["until"] is None
    heading = path(
        f'<a href="{esc(check_href(evidence["check"]))}">{esc(evidence["check"])}</a>'
        f"{badge('quarantined') if under else ''}",
        *group,
        current=time_html(opened["at"], opened["clock"]) + episode_badges(evidence),
    )
    live = stream is not None and evidence["closed"] is None
    # A polite live region: shown, it is announced when a screen reader is
    # idle, never interrupting; hidden, it is silent.
    newer = (
        f'<span id="newer-facts" hidden role="status" aria-live="polite"'
        f' data-check="{esc(evidence["check"])}" data-group="{esc(evidence["group_key"])}">'
        f'<a href="{esc(href)}">newer facts · reload</a></span>'
        if live
        else ""
    )
    # The stream's one listener hands its deltas to no swap. An `sse-swap`
    # element's message goes to htmx's swap, and `hx-swap="none"` stops only
    # the main swap, not the message's out-of-band ones: a delta is the
    # status page's, its trim deletes `<li id="f-<lsn>-<index>">` rows, and this
    # page's episode timeline uses those ids, so an open page lost a fact
    # row. An `hx-trigger="sse:delta"` element with no request attribute
    # gets the message as events only (`htmx:sseMessage`, which the script
    # reads) and swaps nothing. Options were the script cancelling
    # htmx:sseBeforeMessage here (the page then one script error from the
    # swap), a second event name for alert pages (a second renderer per
    # follower) or this.
    listener = '<div hx-trigger="sse:delta" hidden></div>' if live else ""
    start, end = fitted(evidence, chart, newest)
    facts = placed(evidence, places)
    body = (
        as_of_header(assets, evidence["lsn"], newer)
        + '<main class="alert">'
        + heading
        + '<div class="cards">'
        f"{why(evidence, href)}"
        f"{status(evidence, href, newest)}{who_knows(evidence, href, unsent)}</div>"
        f"{_charts()}"
        f"{_strips()}"
        # The marble diagrams stay full width, between the chart and the two
        # columns; under them, what happened beside what it was checked by.
        f'<section id="marbles"><h2>the check, sample by sample</h2>'
        f"{diagrams(evidence, [*lead, *chart['points']], decisions, unsent)}</section>"
        f'<div class="columns"><div class="column">{episode_timeline(evidence)}</div>'
        f'<div class="column">{versions(evidence)}</div></div></main>{listener}'
    )
    # `stream is not None` again: `live` implies it, but mypy does not carry
    # a narrowing through a boolean variable.
    attrs = (
        f' hx-ext="sse" sse-connect="{esc(stream_url(stream))}"'
        if live and stream is not None
        else ""
    )
    return document(
        f"{evidence['check']} · gregoreo",
        body,
        assets,
        live=attrs,
        scripts=(assets.chart,),
        newest=newest,
    )
