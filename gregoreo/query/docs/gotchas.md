# Gotchas: query

Behaviour of `query` and `explain` that is correct, deliberate, and still
likely to surprise you: the pages, the charts and strips, the answers, the
explorer's fold and the followers. Each entry says what you might expect,
what happens instead, why, and where the decision is recorded. A gotcha
that spans packages stays in the root [gotchas](../../../docs/gotchas.md).

## Pages and answers

### An episode's strip places definitions and quarantines at a data time they don't carry

- **You might expect:** each fact on an episode's time strip at its own time.
- **What happens:** the strip's axis is the chart's, data time. A definition, a
  removal, a drop or a delivery carries wall time. What closed the alert is
  placed at the last sample of the alert's group before it in the log and from the
  alert's opening on, or at the
  data-time fact before it when that is later: the alert was on until there. A
  delivery is placed at its decision. A quarantine is placed at its failing sample's time, or at the
  data-time fact before it when that is later; on no sample, as a closing is.
  Such a mark is drawn with a dashed tick, and its title says
  "placed …" beside its own time and clock; a quarantine's also names its
  failing sample (labels, value, `at <ms>`).
  A quarantine that the check's removal ended at once is then zero data-time
  wide (drawn 1 px).
- **A failing sample from another group:** it may come from a producer a
  day behind this episode's. The quarantined segment then starts where
  this episode's last decision was, not a day back (where it was not even
  firing), so a firing segment can be zero wide. The other way round is not clamped: a
  quarantine by a producer a day ahead is placed a day ahead, and a
  decision after a re-arm, at its own (earlier) data time, is drawn before
  it. A data-time fact keeps its own time on purpose: a pending decided
  before the firing that opened the episode is drawn before the opening.
- **Why:** data time can lie far from wall time (a backfill, a skewed
  producer); plotting both on one axis would put a definition hours away from
  the decisions it changed. The log's order is the truth about order.
- **Where:** `gregoreo/query/application/placing.py` (module docstring).

### The end of an old alert moves on its page when a segment is deleted

- **You might expect:** the page of a closed alert to say the same for as long as it exists.
- **What happens:** an alert that a definition, a removal or a drop closed ends, in the picture, at
  its group's last sample before that, of those from its opening on. The audit is kept and the samples are not. Once retention
  deletes the segment of that sample, the red region, the firing segment and the
  threshold line end at the data-time fact before it: for an alert that fired steadily, at its opening.
  The mark's title then says "the data-time fact before it" and no longer "the group's last sample
  before it". The facts, their LSNs and their own times stay as they were.
- **The same holds for a moment** while the series log can't be read: the chart's note says why.
- **Why:** nothing left says how long the alert was on in data time. The time of a sample could be
  read from a later segment's snapshot, which keeps it, but the picture would then end at a sample
  that nobody can look at.
- **Two other closings stand at the data-time fact before them,** or at an earlier sample: a series
  of the group that was dropped before the closing is no longer one of its series, so its samples
  don't count; and where the audit does not hold the alert's definition, nothing
  says which series it matched.
- **The first page of such an alert is slow:** its place is read by the log's order, one segment up
  to the closing and one up to the opening. The answer is kept for the pages after it. An alert that
  was both quarantined and closed in wall time has the one up to its opening read twice, as one time
  is kept for each fact and not one for each series of the group.
- **Where:** `sample_places` in `gregoreo/query/application/placing.py`, `last_sample` in
  `gregoreo/query/application/series_cache.py`, `last_before` in
  `gregoreo/query/infrastructure/series_follower.py`.

### A row's history strip is by LSN, not by time

- **You might expect:** a check's history over hours, like the mockup.
- **What happens:** a row strip's x axis is the LSN, shared by every row of
  the page. Busy periods (many samples) are wide, quiet ones narrow.
- **Why:** it mixes definitions and quarantines (wall time) with decisions (data
  time); only the LSN orders them all truly.
- **Where:** `history_spans` in `gregoreo/query/application/strips.py`,
  `gregoreo/query/application/row_strips.py`.

### An open episode's chart ends at the newest sample, not now

- **You might expect:** a chart of an open alert to end at the present.
- **What happens:** it ends at the newest sample time `query` has folded
  (`SeriesCache.newest`), or five minutes past the episode's newest fact if
  that is later. On backfilled data a year old, "now" would squeeze every
  point into the chart's first pixel. A closed episode ends five minutes
  past its closing; one closed by a definition, a removal or a drop (wall
  time) five minutes past the place of that closing.
- **Why:** the axis is data time; the wall clock is another clock. The
  newest sample of the whole log is the closest data-time "now" there is.
- **Where:** `chart_window` in `gregoreo/query/application/chart.py`.

### Two clocks on one page are labelled, never merged

- **You might expect:** one timeline of everything, in time order, on an
  alert's or the shard's page.
- **What happens:** every time on screen says its clock: `10:42:00 UTC
  data` (the sample's own time) or `10:42:05 UTC wall` (the writer's, when
  it wrote the fact), each with an icon and the whole ISO time in its title. Lists
  stay in audit order (LSN); nothing sorts a data time against a wall
  time.
- **Why:** the two clocks can lie a year apart on a backfilled shard (the
  board's own test store does this). A list sorted by "time" across both,
  or a time shown without its clock, reads as one timeline and puts a
  check defined today before samples written for last year.
- **Where:** `time_html` in `gregoreo/query/application/page_parts.py`; a test
  reads every `<time>` and every visible run for an unlabelled time.

### The server renders every time in UTC; the page shows local time

- **You might expect:** the HTML the server sends to hold the times a
  reader sees, in the reader's zone.
- **What happens:** the server renders every time in UTC, labelled
  (`10:40:00 UTC data`, the ISO time in `datetime`), and the zone toggle
  `hidden`. `static/zone.js` then says each time again in the zone the
  reader chose, local by default (`11:40:00 UTC+01:00 data`), and the
  chart's axis labels with it. A test, `curl` or a page with scripts off
  sees UTC; a browser sees local time. The server places the axis' labels
  with room for a date any zone's midnight could add, so a chart's ticks
  may merge where UTC's labels alone would fit.
- **Why:** a stream's delta is one render for every page that follows the
  stream, and must equal the page's own render byte for byte: a time in
  the reader's zone would make it one render per reader. A page with no
  script must still read right, so the server's UTC says it is UTC.
- **Where:** `time_html` and `ZONE_TOGGLE` in
  `gregoreo/query/application/page_parts.py`, `_labels` in
  `gregoreo/query/application/chart_text.py`, and
  `gregoreo/query/adapters/http/static/zone.js`; ADR 0055.

### An alert page's chart is fitted to the episode; the API's window is wider

- **You might expect:** the alert page to draw the window `/api/series`
  answers (five minutes of lead, five minutes past the closing).
- **What happens:** the page fits it to the episode: a lead-in back to the
  last sample at or below the threshold (where the wait began), and at
  least half the episode and a second; a tail of half the episode (a
  second at least) past the closing; an open episode's to the newest
  sample. The API keeps its window, and the marble diagram folds the
  API's samples, which reach further back.
- **Why:** a five-second episode in a ten-minute window is a sliver a few
  pixels wide, and the samples that decided it are one dot. Fitted, the
  episode fills the chart and the lead-in shows what came before.
- **Where:** `fitted` in `gregoreo/query/application/alert_page.py`.

### A marble diagram starts at the last ok sample, not at the series' first

- **You might expect:** an alert page's marble diagram to replay the series
  from its first sample, as the docs' engine does.
- **What happens:** it folds the series phase machine from the last sample at
  or below the threshold before the opening (or the last above it before
  the resolving), whose state is known without the series' history: ok
  (firing) with no window. That sample's own notification is the decision
  recorded at its time, if any: on a flapping series it is the closing of
  the episode before, linked to its fact. A test holds the rows equal to
  the engine's over the series' every sample. With no such sample before the opening it folds from the
  first one that the check judged of the series.
- **Under a `Duration` debounce** the chart's answer reaches back only the
  debounce's span, which starts one sample into the wait, and under `Samples(n)` five minutes. For the
  diagram the page reads on before that, in windows that double, until it has the beginning
  (`judged_samples`), and the chart's answer stays as it is.
- **Withheld all the same** where retention deleted the beginning, or a window could not be read. A fold
  from the samples that are left might reach the edge, with counts too low. The section says "samples
  read start after its wait" instead. Samples deleted from before the definition are not missed.
- **Cost:** about twice the wait's length in samples. A series above its threshold ever since the
  definition has all of that read, each sample once.
- **Why:** a replay from the first sample reads the series' whole history
  for every page view.
- **Where:** `fold` in `gregoreo/query/application/marble_fold.py`, `diagrams`
  (the honesty guard) in `gregoreo/query/application/marbles.py`.

### A diagram leaves out samples that its chart shows

- **You might expect:** the diagram to begin a wait at the first sample over the threshold on the chart,
  and to show two samples after its edge when the series has them.
- **What happens:** it folds only samples that the check judged by the alert's definition: written
  after it, and before the first of the check's next definition, its removal and the fact it raised
  on. The sample that broke the check is not drawn, nor any while it was quarantined. A check
  may raise as a later start replays a sample that it judged live: the samples up to the alert's own
  decisions are drawn then too, as those prove it. Those of an older or a later
  life of the series are another series'. With 0.85, 0.85
  before a change to `threshold 0.8, debounce 3` and 0.86, 0.86, 0.86 after it, the wait counts the
  last three. Before and after are told by the order of the log, since a sample has its sender's clock.
  While the log can't be read no diagram is drawn.
- **Why:** a diagram shows what the check did, and a check judges from its definition on (ADR
  [0089](../../../docs/adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)).
  The chart shows a series, the diagram what the check made of it.
- **Cost:** one segment read up to the definition and one up to what ended the judging, each once for a
  series.
- **Where:** `gregoreo/query/application/judged_samples.py`, `tests/test_diagram_after_a_definition.py`,
  `tests/test_a_diagram_shows_what_the_check_did.py`.

### A marble diagram may end at its edge

- **You might expect:** every diagram to show two samples after its edge, when
  the series has them.
- **What happens:** the opening's ends at its edge when a definition or a removal closed the alert.
  The check judged the samples between the two, and they are not drawn: the fact that closed the
  alert has no data time, so no column can show it, and the diagram would end with an alert that is
  still on. Any diagram ends before the first sample that the check did not judge (above).
- **With no edit at all** a diagram can end early too, and the page does not
  say why:
  - in a group of several series the diagram draws one. When it falls and
    another keeps the alert on, its fold says ○ and the audit does not;
  - a damaged log or audit disagrees with the fold the same way: `verify` tells it.
- **Where:** `diagrams` and `Decision` in
  `gregoreo/query/application/marbles.py`.

### An alert keeps its page and loses its diagrams

- **You might expect:** an alert's page to draw its opening for as long as the
  page exists.
- **What happens:** the audit is kept and the samples are not. Once retention
  has deleted the sample of a decision, its diagram is not drawn, and the
  section says that the series has no retained sample at that time. When all
  that the check judged up to the chart's end is deleted and later samples are
  there, it says "none of the samples that the check judged is in this chart". The
  other decision's diagram is drawn while its sample is there. In a group of
  several series, a closing by another series than the one drawn (the
  opening's) is not drawn either, and the section says so.
- **Why:** a diagram says which samples made the decision. The nearest sample
  left would be marked as a decision that it did not make.
- **Known limit:** the phase row is folded again from the samples, by the
  recorded definition, and not read from the audit's phase entries, which hold
  each phase the check was in. So it needs a sample at which the phase is known.
  Reading the phase entries is the repair.
- **Where:** `_rule` in `gregoreo/query/application/marbles.py`.

### A row's history strip shows each column's worst state, not every flap

- **You might expect:** a check row's strip to draw every episode, so
  counting its red segments counts its flaps.
- **What happens:** the strip is bucketed: at most 63 columns over the
  page's shared axis, each the worst state of its LSNs (quarantined, then
  firing, then ok, then removed), and a 12-unit cap at the end in the state
  now. A check that flapped 240 times in a stretch shows that stretch red
  throughout. Every row of a page shares one axis, so a row that began
  later starts with `removed` columns (it was not defined yet). On the status
  page the axis ends just past the checks' newest fact, not at the
  header's LSN: an entry that touches no check (a leader change, a
  compaction) moves no strip. The strip fills its cell, stretched, so it
  carries no glyph: the state is its colour, its height (taller is worse)
  and its title.
- **Why:** a segment per span grew the checks section without bound (342 KB
  at 240 flaps, re-sent with every decision), and the state now was a
  sliver at the end. Bucketed, a row is at most 64 segments; the check's
  page lists every episode.
- **Where:** `row_strip`, `columns` and `shared_axis` in
  `gregoreo/query/application/row_strips.py`.

### A page's column count follows the screen, and a column needs `min-width: 0`

- **You might expect:** a breakpoint to decide how many columns a page has
  (two from some width), and a grid column never to grow wider than its
  share of the screen.
- **What happens:** each group of sections (`.columns`) and the alert page's
  `.cards` is `repeat(auto-fit, minmax(min(100%, N), 1fr))`: as many
  columns as fit at N px each (600 for a group, 240 for a card), one on a
  phone, and no media query involved. `min(100%, N)` keeps the one track
  of a screen narrower than N at the box's width; a plain `minmax(600px, …)`
  scrolls a phone sideways. A grid item's `min-width` is `auto` (its
  content's width) by default, so one long line in a `<pre>` widens its
  column past the screen: `.column` sets `min-width: 0`. The side gutter
  grows from 24 px to 48 px (`clamp`) only from 720 px; a phone's stays
  16 px, the width its chart and diagrams are drawn for.
- **Where:** `.columns`, `.column` and `.cards` in
  `gregoreo/query/adapters/http/static/shard.css`; the groups in
  `status_page` (`fragments.py`), `check_page` (`pages.py`) and `diagrams`
  (`marbles.py`); `tests/test_page_layout.py`.

### An SVG with a viewBox scales its text with the screen

- **You might expect:** a chart drawn with an 11-unit font to show 11 px
  text, and `width="100%"` to make it wider on a wider screen.
- **What happens:** an SVG with a viewBox and a box width scales everything
  in it, text, dots and strokes, by box width over viewBox width, and keeps
  its aspect, so its height grows too. The alert chart, laid out 800 wide
  and 220 tall, was about 650 px tall at 2560 px, with 32 px text.
  `preserveAspectRatio="none"` alone fixes the height but stretches the
  text sideways and turns dots into ellipses.
- **What the page does:** the chart and the episode's strip are two SVGs.
  The outer one has no viewBox, a 100 % width and a height in px: it is
  drawn in the page's pixels, and every `text`, `use` and `circle` is in
  it, its x a percentage of the width and its y in px. Inside it, a
  stretched SVG (the viewBox, `preserveAspectRatio="none"`, 100 % × 100 %)
  holds the rects, lines and series. Its strokes are
  `vector-effect: non-scaling-stroke`; otherwise a 1.5 px line would be
  4.5 px wide when stretched three times. A pattern stretches too (its 45°
  stripes lean flat), so whatever is hatched (pending, resolving,
  the no-samples band) is drawn in the
  outer SVG, its x and width in %, its tile in user space. A label's
  offset from its dot is in layout units, so it stretches a little with
  the plot.
- **Testing lesson:** a font-size attribute says nothing about the drawn
  size; a test must check that no ancestor up to the picture has a
  viewBox (`tests/test_page_layout.py`).
- **Where:** `share` and `stretched` in `gregoreo/query/application/svg_parts.py`,
  `chart_svg` in `gregoreo/query/application/svg.py`, `episode_strip` in
  `gregoreo/query/application/strips.py`, and the `vector-effect` rule in
  `gregoreo/query/adapters/http/static/shard.css`.

### An icon's anchor is its centre in a stretched picture

- **You might expect:** an event icon placed at `x = fact − w/2` (its left
  edge) as a share of the strip's width to stay centred on its fact.
- **What happens:** the share stretches with the picture and the icon's
  width (11 px) does not. Placed by its left edge, its centre misses the
  fact by w/2 × (stretch − 1) px: about 11 px when an 800-unit strip is
  shown 2400 px wide. A nudge that keeps two icons at one time apart,
  written as a share, grows the same way: 11 units drawn as 33 px.
- **What the strip does:** an icon is placed in two parts. A nested
  `<svg x="P%" overflow="visible">`, with no viewBox, is the fact's x, a
  share of the width. The `<use>` inside it is offset in px: −w/2 plus its
  nudge. The dashed wall tick sits at the same offset + w/2. The nudges
  are worked out in px at the least scale the strip is shown at
  (`LEAST_SCALE`, 672 / 800). Wider, facts only move apart and an icon
  only moves away from the right edge, so what neither overprints nor
  clips there holds at every width.
- **Testing lesson:** a position read as one number in layout units can't
  tell an anchor from an offset; the tests read `(share, px offset)`
  (`placement` in `tests/board_tools.py`) and check every scale from
  672 / 800 to 3.
- **Where:** `episode_strip` and `LEAST_SCALE` in
  `gregoreo/query/application/strips.py`.

### A narrow range gets coarse y ticks, one axis in one form

- **You might expect:** a chart's y ticks to be as fine as its range, so
  a `fired` at 0.8984375 under a threshold of 0.9 reads against ticks such
  as 0.8985 and 0.899.
- **What happens:** the ticks are the finest round step whose numbers fit
  the gutter in four characters, in one form for the whole axis: every
  number written whole, or every one with one SI prefix (`0` stands in
  any). Around that `fired`, a step of 0.001 reads `899m` and `900m`, and
  the y range grows to them; the threshold's tick reads `900m` while its
  label says `> 0.9`. Whole is tried first (`0 0.5 1`), then a prefix:
  `1.5G 1.6G`, `9k 10k 11k`, `120µ 125µ 130µ`. A value beyond about 1e18
  or under 1e-12 gets no tick.
- **Why:** the gutter is 40 units at every width, the strip's too, so a
  chart and its strip start their time at one x; `0.8985` ran past a
  phone's picture. A tick never rounds its value (it is its gridline's),
  so the step coarsens instead. Two forms on one axis (`899m` beside
  `0.9`, `9000` beside `10k`) read as two units. The exact value is in the dot's title
  and the point's label.
- **Where:** `round_ticks` in `gregoreo/query/application/svg.py`.

### An open alert's line can stop mid-chart

- **You might expect:** an open alert's series line to reach the chart's
  right edge.
- **What happens:** an open episode's chart runs to the newest sample the
  log holds (any series'); a series that went quiet before that ends where
  its own samples do. The chart says so: a muted `last sample HH:MM:SS
  data` at the line's end, and a hatched band from there to the edge.
- **Why:** cutting the window at the series' own last sample would hide how
  long the alert has stayed open since; drawing the line on would invent
  samples.
- **Where:** `_no_samples` in `gregoreo/query/application/svg.py`; the label is
  centred on the line's end, slid along to stand over the plot: ending
  there, on a phone's chart it ran over the y ticks.

### A chart's axis tick can stand for several times

- **You might expect:** one tick on an alert chart's time axis per
  decision dot, each labelled with its dot's time.
- **What happens:** dots whose labels would overprint each other (a flap,
  a second apart; on a phone, a minute apart) share one tick. It says its
  earliest decision's time, at that decision's place; its title lists
  every time, whole (ISO), and its `data-times` holds them in ms. Merged
  with the chart's start or end, it still says the decision, so the axis
  may have no label at its start or end; only a tick holding no decision
  says the start's or the end's time. The date is on the first tick and
  on a tick where the day changes, by the time each says.
  On a phone, a chart across midnight may be one label, the later day's,
  the earlier day named only in the tooltips. With three or more dots the
  greedy merge (first crossing first) may label fewer decisions than a
  best layout would, and its work grows with the square of the dots;
  both are deferred until more point facts reach the axis (today an
  episode has at most two dots).
- **Why:** a dropped label would leave its time on no tick, and a second
  row of labels has no room on a phone's chart. A decision is what the
  axis is for; a tick that said the start hid `fired`, 3 s after it, at
  every width.
- **Where:** `axis_ticks` in `gregoreo/query/application/chart_text.py`.

### An alert of a quarantined check reads firing, and a closed one closed

- **You might expect:** an alert a quarantine holds to show a state of its
  own ("frozen"), and a closed episode to show "resolved", or ok in green.
- **What happens:** the alert's badge is `firing`, and a yellow
  `quarantined` badge stands beside its check's name (the open-alert row's
  name cell, the alert page's crumb to the check); `/status` counts it as "1 open alert
  quarantined", and its evidence says `quarantined_since`. A closed
  episode's badge is a muted outline, `closed · <cause>` (`sample`,
  `defined check`, `dropped series` or `removed check`), whatever closed it.
- **Why:** an alert is ok or firing, never anything else (ADR 0028). A
  quarantine changes the check, not the alert: nothing decides for it, so
  it is still firing, and the check's state (`quarantined`) says why. A
  closing by a removal or a dropped series is no "all is well", so it
  takes no green.
- **Where:** [ADR 0061](../../../docs/adr/0061-one-word-per-state-one-colour-per-word.md);
  `alert_cards.episode_badges`, `fragments.open_alerts`.

### A quarantined or removed check's series rows say the series' own state

- **You might expect:** a quarantined check's page to badge every series
  row `quarantined` (and a removed check's `removed`), as each row's strip ends
  in the check's overlay.
- **What happens:** a row's badge and its `data-state` are the series'
  own state: `firing` while it has an open episode, else `ok`. The check's
  state stands on the check axis (the page's h1, the crumb, the
  `quarantined` marker beside its name); the strip keeps its overlay, so
  its last segment can say `quarantined` or `removed` beside a `firing` or
  `ok` badge.
- **Why:** one word per axis (ADR 0061): a series is ok or firing, and
  quarantined or removed is what the check is. A row that said the check's
  state would hide which series still fire while nothing decides for
  them.
- **Where:** `check_page`'s `_series_rows` in `pages.py`; `strips.history_spans` for the strip.

### The marble diagram is the one place a phase is in capitals

- **You might expect:** every state word on a page in lowercase, as the
  domain spells it.
- **What happens:** a marble diagram's columns still carry the docs'
  phase codes (`OK`, `PEND`, `FIRE`, `RESOLV`) in `data-phase`, and its
  legend shows each code it uses beside its word (`PEND pending`). Its
  edge label and its columns' tooltips say the domain's word.
- **Why:** the codes are gregoreo/facts/docs/checks.md's notation, whose diagrams run as
  tests; the page's diagram is held equal to them. The legend explains the
  codes, so they are no second vocabulary.
- **Where:** `gregoreo/query/application/marbles.py` (`legend`), ADR 0061.

### The palette's values are derived, so a new colour is not picked by eye

- **You might expect:** to add or adjust a colour by editing a hex value.
- **What happens:** tests/test_palette.py holds the rule, not the values:
  shard.css's `:root` equals the Python palette token for token, the
  neutrals are one hue on a rising ramp, and the six semantic hues share
  one OKLCH lightness and chroma. A hex tuned by
  eye fails it, and a new semantic hue starts at L 0.76, C 0.12 at its own
  hue. firing's red is softer than before (C 0.12, was 0.18) for this.
  A colour written in a shard.css rule outside `:root` fails too, a
  banner's ground included: it is a token, a tint of its state's hue.
- **Why:** so no meaning is louder than another by accident.
- **Where:** `gregoreo/query/application/svg_parts.py` (its derivation table),
  ADR 0061.

### A decision dot's word names the state it enters, not its edge

- **You might expect:** a dot's past-tense word (`fired`, `closed`) to name
  the edge it decided.
- **What happens:** the word is looked up by the state the decision
  enters (`DECISION_WORDS`). For every edge recorded today, ok to firing
  and back, that is the edge's past tense. A resolving to firing dot, an
  aborted resolve, would read `fired`, though nothing fired, and a pending
  to ok dot `closed`.
- **Why:** an alert transition is only ok to firing or back until phase
  facts are in the log; keying the word by both states waits for them.
- **Where:** `DECISION_WORDS` in `gregoreo/query/application/svg.py`.

### "Newer facts" can show for a fact of the whole check, or one the page holds

- **You might expect:** an open episode's page to show "newer facts ·
  reload" only when that episode got a new fact.
- **What happens:** it shows for a fact of the page's episode (a decision,
  a failing delivery or a delivery of its group) and for a fact of every
  episode of its check, which names no group: a definition, a removal, a quarantine, a
  delivery of a check's closing. It can also show for a fact the
  page already holds, when that fact was folded between the page's
  stream position and its evidence read. A scraping leader change or a
  restored delivery, which join an open episode's facts but name no
  check, does not show it.
- **Why:** a delta names each fact's check (`data-fact-check`) and, for a
  fact of one episode, its group key (`data-fact-group`), which with the
  check names the episode; matching on the check alone lit a per-host
  check's page for every host's fact. The position is taken before the
  evidence is read, so a fact in between is sent again (one reload too
  many) rather than lost (a stale page with no sign).
- **Where:** `delta_fragments`'s `_fact_episodes` and `_fact_marker` in
  `gregoreo/query/application/fragments.py`, `respond`'s `_episode_page` in
  `gregoreo/query/adapters/http/query_http.py`, `static/shard.js`.

### `hx-swap="none"` still runs a message's out-of-band swaps

- **You might expect:** an element that takes a stream's message with
  `sse-swap="delta" hx-swap="none"` to swap nothing into the page.
- **What happens:** `hx-swap="none"` stops only the main swap. htmx still
  runs every `hx-swap-oob` element in the message. A delta is the status
  page's: its trim carries `<li hx-swap-oob="delete" id="f-<lsn>-<index>">` for
  the rows the shard timeline pushed out, and an alert page's episode
  timeline uses the same `f-<lsn>-<index>` ids, so an open alert's page lost a
  fact row (a failed delivery, the who knows card's evidence) once 50
  newer facts arrived. The page only listens: an element with
  `hx-trigger="sse:delta"` and no request attribute (`hx-get` and the
  like) gets the message as events (`sse:delta`, then `htmx:sseMessage`,
  whose detail is the message), and the SSE extension hands it to no
  swap.
- **Testing lesson:** the node harness runs no htmx, so "the script changes
  nothing else" held for the script while the page still swapped. The
  harness now follows the SSE extension's two paths (`registerSSE`): an
  `sse-swap` element's message is a swap, an `hx-trigger` one's only
  events, and a test asserts no swap on an alert page.
- **Where:** `episode_page` in `gregoreo/query/application/alert_page.py`,
  `static/sse.js` (`registerSSE`), `tests/js/chart_harness.js`.

### An event icon can stand a few pixels off its time

- **You might expect:** each event icon under the strip centred exactly
  on its time.
- **What happens:** a decision and its delivery share a time (a delivery is
  placed at its decision); their icons would print one over the other.
  The later one, in time order and then audit order, is nudged right by
  an icon's width (11 units), and so on along a run of them; a run that
  would pass the strip's right edge is nudged left from it instead, its
  last icon ending at the edge, so icons before a run's time can stand
  early. A wall-clock mark's dashed tick stands under its icon's centre,
  not at its time. Each title still says its LSN and its clock. A run so
  long that, pushed left from the right edge, it would pass the left edge
  too (more marks than the strip's width over an icon's) is not handled:
  no real episode reaches it, since a mark is a decision, a delivery or a
  problem fact of one episode.
- **Why:** one merged mark would give a timed decision and a placed
  delivery one title and one dashed tick; nudging keeps one mark per fact.
- **Where:** `episode_strip` in `gregoreo/query/application/strips.py`.

### The shard timeline shows only the shard's own facts

- **You might expect:** every audit entry on the status page.
- **What happens:** it lists facts that belong to no one check or alert (scraping facts,
  delivery failed and restored, drops, retention, compaction). A transition, a definition, a removal or a
  quarantine is on its check's page and card. The list holds the newest 50; "older" loads the next 50
  below. When new rows push rows out of the live 50, the loaded older pages
  are cleared too (they would no longer join the list), and "older" starts
  again below it.
- **An "older" click can do nothing:** an older page in flight when new
  rows push rows out is dropped on arrival (its `data-before` is no longer
  what the button asks for; `static/shard.js`), so no row is lost below a
  gap and no id is shown twice. Clicking "older" again loads the right page.
- **Why:** a status page with every decision would be a log, not a summary;
  and a page left open for days must not grow without bound.
- **Where:** `gregoreo/query/application/fragments.py` (`PAGE_ROWS`,
  `delta_fragments`'s `_timeline_delta`, `timeline_page`), `gregoreo/query/adapters/http/static/shard.js`.

### An alert can read "not sent ✗" while nothing is wrong with delivery

- **You might expect:** "not sent ✗" only while a delivery has failed or is overdue.
- **What happens:** an alert's page and its check's say so from its decision until a
  `Delivered` names it. With no problem open that can be the moment before its
  delivery is recorded. The evidence's `blocked_by` is null then. The status page
  [says "owed" first](#a-checks-page-and-an-alerts-page-say-not-sent-at-once).
- **And for good:** an alert that a quarantine superseded before it was delivered
  reads so though the banner counts nothing owed. It is owed no more, and nobody
  was told of it.
- **But:** a marble diagram keeps `●` for an opening that a closing superseded, though
  no `Delivered` names it: the closing says all a receiver still needs. `●` says
  that the alert went firing.
- **Why:** an episode is not sent when a decision of it is owed or its latest one has
  no whole `Delivered`, the one rule of every page. `blocked_by` only says why a decision
  waits, and with no open problem there is no fact to name.
- **Where:** `ShardView.unsent` in
  `gregoreo/query/domain/shard_view.py`, `blocked_by` in
  `gregoreo/query/application/evidence.py`, ADR
  [0045](../../../docs/adr/0045-query-process-and-explain.md) ("Notifications owed").

### The status page and `/status` can call a delivery overdue at different moments

- **You might expect:** the status page and the gateway's `/status` to agree at every moment on
  whether a delivery is overdue, as both go by one rule and one limit.
- **What happens:** one of them can say it before the other. With `query` restarted
  during an outage, `/status` stays 503 while the page says "1 notification owed" and starts its 60
  seconds again. "Since" in the banner is then a moment after that restart.
- **Why:** `/status` asks `ingest` at each request, so it is judged afresh each time, and `query`
  judges at each sound tick. But each wait starts when its own process first sees the oldest, and
  they differ by as much as those moments do. Two things set them apart: a restart of either
  process, and a notification decided without a frame of this gateway (reported by another client of
  the port, or decided at a start of `ingest`), which the gateway first sees at its next frame.
- **Where:** `BoardWatch` in `gregoreo/query/application/board_watch.py`, ADR
  [0084](../../../docs/adr/0084-query-judges-what-is-owed-by-its-own-watch.md); the gateway's side is
  in [its gotchas](../../gateway/docs/gotchas.md#the-wait-is-measured-between-acknowledgements).

### A check's page and an alert's page say "not sent" at once

- **You might expect:** an alert that the status page calls "owed" to be "owed" on its own page too.
- **What happens:** the status page says "owed" until the delivery is overdue or a delivery problem
  opens, and "not sent ✗" from then on. The check's page and the alert's say "not sent ✗" from the
  decision.
- **Why:** those two pages are not patched live. An "owed" there would still be on the screen after
  the wait turned overdue; "not sent" stays true until the delivery is recorded.
- **Where:** `board_alerts` in `gregoreo/query/application/board.py`, ADR
  [0045](../../../docs/adr/0045-query-process-and-explain.md) ("What the status page says of what is
  owed").

### A status page that cannot read the audit does not call a delivery overdue

- **You might expect:** the page to say "delivery overdue" once 60 seconds went by with the same oldest
  owed, whatever else is wrong.
- **What happens:** while the audit cannot be read, the page stays as it was: a quiet line stays a quiet
  line, and a banner stays a banner. The reader's state says why. If the first sound read shows the same
  oldest, and it has waited for 60 seconds by then, it is overdue at once, "since" the moment the wait
  began.
- **Why:** `deliver` may be delivering all along, and its `Delivered` stands in the part that was not
  read.
- **What to do:** ask `/status`, which does not read the audit.
- **Where:** `LiveShard.tick` in `gregoreo/query/application/live_shard.py`, ADR
  [0084](../../../docs/adr/0084-query-judges-what-is-owed-by-its-own-watch.md) ("When the watch is
  told").

### An open page goes on saying "delivery overdue" after a restart of `query`

- **You might expect:** an open status page to say what one loaded at the same moment says.
- **What happens:** `query` restarts while a delivery is overdue. The page that was open goes on saying
  "delivery overdue" and "1 problem". One loaded after the restart says "1 notification owed" and "no
  problems". They agree again at the next decision, delivery or other entry that can move the board, or once the
  wait is overdue for this `query` too, at most a minute after it first saw the oldest,
  or longer while it cannot read the audit soundly to its end.
- **Why:** the wait starts again with `query`, and no entry says so. A browser that reconnects lacks
  nothing, so nothing is sent. The older page is right: the notification is still owed. The new
  watch does not know yet for how long.
- **What to do:** nothing. `/status` is 503 all along, unless the gateway was restarted too.
- **Where:** `LiveShard.overdue_at` in `gregoreo/query/application/live_shard.py`, ADR
  [0084](../../../docs/adr/0084-query-judges-what-is-owed-by-its-own-watch.md) ("Whether the overdue
  word still holds").

### A firing duration moves only when a sample arrives

- **You might expect:** "firing 12 min so far" on an open alert to count up
  with the wall clock, and a duration for every state.
- **What happens:** an open alert's row and a check page's open episode
  say `firing … so far` from its opening to the newest sample the series
  log holds, in data time; with no new sample it stands still. A closed
  episode says how long it fired, opening to closing (on its alert page's
  status card, `lasted … data`). A closing with no
  data time (a removal) or a wall-clock end says no duration. The pending and
  resolving phases say none, and a check row still has no count of series.
- **Why:** data time is the alert's own clock: a wall-clock "so far" would
  move while no sample arrives, and a replay would say another thing than
  the live page. Pending and resolving durations wait for the facts of
  those states (explorer part 2); inferred from samples, they would not be
  read from the audit.
- **Where:** `firing_html` in `gregoreo/query/application/page_parts.py`;
  `open_alerts` in `gregoreo/query/application/fragments.py`, `check_page`'s `_episode` in
  `gregoreo/query/application/pages.py`, `status` in
  `gregoreo/query/application/alert_cards.py`.

### A check named `.` or `..` is linked by query, not by path

- **You might expect:** `/checks/..` for a check named `..`.
- **What happens:** its links are `/checks?name=..` and
  `/alerts?check=..&group_key=…&opening_lsn=…`; every other name keeps its
  path form.
- **Why:** a browser resolves a `..` path segment before it asks, and the
  URL standard counts `%2e%2e` as one too, so `/checks/..` would load `/`. Refusing such
  names in a definition was the other option; it would refuse a check
  that `ingest` already accepts.
- **Where:** `alert_href`, `check_href` in `gregoreo/query/application/page_parts.py`;
  `gregoreo/query/adapters/http/query_http.py` (routes).

### A static file asked for by another version is not cached

- **You might expect:** every `/static/` answer cached for a year.
- **What happens:** only when `?v=` is the version of the file served now.
  Without it, or by an older version (a page rendered before an upgrade),
  the answer is today's bytes with `Cache-Control: no-store`.
- **Why:** a browser would otherwise keep today's bytes for a year under the
  old version's URL.
- **Where:** `gregoreo/query/adapters/http/query_http.py` (`_static`).

### A symbol copied from Lucide's sprite can draw nothing

- **What happens:** a symbol added to `static/icons.svg` as the release has
  it can leave a gap on the page: its id is there, no request fails, and
  nothing is drawn.
- **Why:** Lucide keeps a renamed icon's old name as a symbol that only
  points at the new one (`trash-2` is `<use href="#trash" />`), and the
  subset does not hold the new one. Copy the shapes of the symbol it points
  at. The licence follows the icon, not its name: `icons.LICENSE` lists
  `triangle-alert` as `alert-triangle`.
- **Where:** `gregoreo/query/adapters/http/static_files.py` (`VENDORED`);
  `tests/test_sprite.py`; ADR
  [0045](../../../docs/adr/0045-query-process-and-explain.md) ("The vendored
  files").

### A removed check keeps its history

- **You might expect:** a check that was removed to disappear from
  the explorer.
- **What happens:** it moves to the `removed` section of the status page and
  `/api/shard`, with every episode, delivery and quarantine it ever had;
  `gregoreo explain` still explains its alerts.
- **Why:** the audit outlives retention (ADR [0031](../../../docs/adr/0031-audit-log.md)),
  and "why did this fire last month" is asked of checks that are gone.
- **Where:** `gregoreo/query/domain/shard_view.py`, ADR [0045](../../../docs/adr/0045-query-process-and-explain.md).

### A name removed and added again is one check

- **You might expect:** the re-added check to start a fresh history, and
  each version of a check to be a check of its own.
- **What happens:** the explorer lists checks by name. A name is live
  from a definition to its removal; removed and defined again,
  it is the same check, with a gap between its live `periods`; a new
  version continues its history, but closes an open alert.
- **Why:** a new version is the same check with a new definition; listing
  each version would list every edit as a removed check.
- **Where:** `gregoreo/query/domain/shard_view.py`, ADR [0045](../../../docs/adr/0045-query-process-and-explain.md).

### A changed check is a new check, and its old rule stays readable

- **You might expect:** an old alert to be explained by the check as it is defined last, or by
  nothing once the check was edited.
- **What happens:** an edit makes another identity, with a `CheckDefined` of its own. An alert is shown
  with the definition it opened under, so one opened under 0.9 says
  0.9 after the threshold became 0.8. Under one name the check's page lists every version.
- **Why:** the audit holds each definition as a fact and is never deleted (ADR
  [0085](../../../docs/adr/0085-a-checks-definition-is-a-fact.md)). `query` finds it by the LSN of that fact,
  not by the version: two definitions may share one, as it is 64 bits of a hash, and each alert
  still has its own rule (ADR [0089](../../../docs/adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)).
- **Where:** `Explorer.definition` in `gregoreo/query/application/explorer.py`,
  `tests/test_definitions_from_the_log.py`.

### One removal in the audit is a row, and another is none

- **You might expect:** every `CheckRemovedEntry` of the audit to be a `check_removed` row, or
  none that belongs to a changed check to be there at all.
- **What happens:** beside a definition of another version, the entry says what that definition did
  to the version before. The row `check_defined` tells it, with its `change`, and the alert that
  ended there is closed by `defined check`. Only a removal that stands for itself is a row.
- **Why:** one edit is one fact. Told as a removal as well, a check that never stopped running
  would read as taken away.
- **Where:** `CheckLives.removed` in `gregoreo/query/domain/check_lives.py`, ADR
  [0086](../../../docs/adr/0086-a-checks-removal-is-a-fact-that-cites-its-definition.md).

### A label with no room is left out of the picture

- **You might expect:** every decision on the chart to have its word (`fired`, `closed`) at its dot.
- **What happens:** a word that would stand on another label, on both sides of its dot, is left
  out. The dot stays, and its title has the whole words.
- **Why:** a label over another one can be read as neither.
- **Where:** `beside` in `gregoreo/query/application/chart_text.py`.

### `query` folds the whole audit at start

- **You might expect:** `query` to answer at once, like `ingest`'s local
  start.
- **What happens:** it reads `audit.log` from its header, in chunks of
  1000 whole writes per tick, and answers meanwhile: each answer is true as
  of its `lsn`, and `reader.caught_up` is false until the fold reaches the
  file's end. The audit is never deleted, so this grows with the shard's
  life.
- **Why:** the view is a fold of the audit and nothing records a
  checkpoint of it yet; bounding it is a later project.
- **Where:** `gregoreo/query/application/live_shard.py` (`WRITES_PER_POLL`),
  ADR [0045](../../../docs/adr/0045-query-process-and-explain.md).

### A definition of other semantics is shown and not interpreted

- **You might expect:** an old alert to keep its threshold on every page,
  since its definition is in the log.
- **What happens:** after a release that raises `EVALUATION_SEMANTICS`, the
  definitions written before it are shown as they are stored, keys sorted, with
  a note that names their number. No rule stands on the check's page, no
  threshold beside a value or on the chart, and there is no marble diagram. The
  same is true of a later release's definitions, read after a step back. A
  start defines no check anew, so it holds of the checks in force too, until
  a client defines them again.
- **Why:** the number says that the same keys may decide differently. A rule
  read from them could explain an alert by what did not decide it.
- **Where:** `gregoreo/query/application/definitions.py` (`interpreted`),
  ADR [0085](../../../docs/adr/0085-a-checks-definition-is-a-fact.md).

### A drop's closing is stamped in wall time

- **You might expect:** every decision of an episode in data time.
- **What happens:** an alert closed by a series drop carries the drop's
  own time, wall time (`"clock": "wall"`), since no sample decided it. On
  an episode's time strip it is *placed*, not plotted at that time.
- **Why:** a TTL drop is decided by the wall clock at a roll, a temporary
  exception to "the wall clock decides only which facts are written" (ADR
  [0032](../../../docs/adr/0032-serve-and-query-are-separate-processes.md), amendment of
  2026-12-13); an operator's drop is wall time by nature.
- **Where:** `transition_clock` in `gregoreo/query/application/facts.py`, ADR [0045](../../../docs/adr/0045-query-process-and-explain.md).

### A retention of the active segment stops the fold

- **You might expect:** a fact the fold cannot use to be skipped, like a
  drop for a segment it never saw.
- **What happens:** a `RetentionForced` that names the active segment is
  refused with `retention of the active segment <start>`, before the series
  state changes at all.
- **Why:** retention deletes only closed segments, and `ingest`'s log
  refuses any other, so such a feed is broken. Folded, the hot tail's other
  segment would become the active one and the next sample would land in a
  closed segment; an illegal transition is refused, never remapped.
- **Where:** `State.apply` in `gregoreo/query/application/series_state.py`;
  `test_a_retention_of_the_active_segment_is_refused_and_changes_nothing`
  in `tests/test_series_cache_rules.py`.

### Every refused request line gets a status line, HTTP/0.9's shape included

- **You might expect:** a refusal of a request line shaped like HTTP/0.9
  (two words, `BAD /`) to get HTTP/0.9's bare body, as the standard
  library's `http.server` answers it, and the same answer on every
  CPython 3.14.
- **What happens:** `http.server` answers in whatever version
  `parse_request` leaves in `request_version` when it refuses, and that
  changed between patch versions: CPython 3.14.5 left HTTP/0.9 for
  `BAD /` (a bare body, no status line), 3.14.11 clears it first (a status
  line). The same server sent different bytes on the host and in the
  gates container. Guessing from the line's words did not hold either:
  `str.split()` also splits on NBSP (U+00A0, the byte 0xA0 as the line is
  read in latin-1) and SP alone does not split on TAB, so `X \xa0 HTTP/1.1`
  and `GET /\tHTTP/2.0` each counted two words one way and lost the status
  line a client that sent a version needs. So `query`'s refusals
  (`send_error`) always answer in HTTP/1.0: a status line, headers, then
  JSON `{"error"}`. Only a real HTTP/0.9 request, a GET, keeps its bare
  body, answered by its route.
- **Why:** the answer is gregoreo's, the same bytes on every Python; a
  request line's only separator is SP (RFC 9112, section 3), and no
  count of its words decides a refusal's shape. The cost: a refused
  HTTP/0.9 client reads a status line before its JSON.
- **Where:** `send_error` in `gregoreo/query/adapters/http/query_http.py`; found
  by the socket fuzz test in `tests/test_fuzz_decoders.py`, a review probe
  with a TAB and an NBSP before the version, and the Linux-container gates
  on CPython 3.14.11.

## Testing query

### A follower registered is not a follower waiting

- **What happens:** `LiveShard.follow` counts itself in `followers` before it
  first checks for changes and parks in its wait. A test that writes as soon
  as `followers == 1` can land its first writes in that check: they are sent
  at once as a catch-up, not coalesced, and a "one event" test flakes.
- **What to do:** wait until `LiveShard.parked` counts the follower: it is
  counted under the lock its wait then releases, so the next change wakes
  it.
- **Where:** `tests/test_live_stream.py`
  (`test_fifty_writes_within_the_window_arrive_as_one_event`).

### A test beside the poller waits, it does not tick

- **You might expect:** `while live.tick(): pass` folds the whole audit, also
  while `serve_query` runs.
- **What happens:** its poller ticks the same shard. A tick reads the audit
  before it takes the lock and folds after, so a second one between the two
  reads nothing, folds nothing and answers that nothing is behind: a page asked
  then is a 404.
- **What to do:** inside `serving` (`tests/test_query_http.py`), wait until
  `shard()["reader"]["caught_up"]`, which is false before the first fold. For
  what is written while it serves, wait for its LSN as well.
- **Where:** `tests/test_diagrams_of_what_is_left.py`; `LiveShard.tick` in
  `gregoreo/query/application/live_shard.py`.

### The `-m js` suite needs node

- **What happens:** `uv run pytest -m js --no-cov` runs the page's script
  (`static/shard.js`) in node (`tests/js/shard_harness.js`): the stale
  older page rule against the Python one, and the listeners a request
  leaves. Without `node` on the PATH every test there is skipped, not
  failed; the default run deselects the marker, like `containers`.
- **What to do:** install node before the pre-PR gate; a skipped `-m js`
  run is not a green one.
- **Where:** `tests/test_shard_js.py`, `pyproject.toml` (markers).

### A `ShardView` can hold NaN: compare two folds by repr or as JSON

- **What happens:** a quarantine's cause keeps the failing sample's value,
  and a staleness marker is NaN. NaN != NaN, so two folds of the same audit
  compare unequal with `==`.
- **What to do:** compare what a fold holds by `repr`, or compare the
  answers, which write NaN as the string `"NaN"`. The equivalence machine does
  (`_same` in `tests/test_shard_view_machine.py`).

### A row's own grid cannot size a column to its widest cell

- **What happens:** each row of a list is its own grid, so a `max-content`
  track is as wide as that row's cell, and the next column starts at a
  different x in every row. The open alerts, the series and the episodes
  lists are therefore grids themselves, and their rows take the list's columns
  (`grid-template-columns: subgrid`): a column is as wide as its widest
  cell across the rows, and the series' strips start at one x.
- **The catch:** a run's episodes sit inside its `<details>`, not in the
  list's grid, so a subgrid there would have no grid to take columns
  from; those rows size their own columns.
- **Why not a wider em:** the texts in one column vary from "45s data"
  to "400d 0h data", and a time's zone suffix from "UTC" to "UTC+14:00".
  The fixed 8em and 10em tracks ran over ("10m 30s data", "firing 6m 30s
  data so far not sent ✗"); 9em, 16em and 18em held every text the test
  board writes but left a column wider than its widest cell, room taken
  from the name and the strip. `max-content` needs no guess either way.
- **Where:** `gregoreo/query/adapters/http/static/shard.css` (the wide screen's
  rows), checked by `tests/test_page_boxes.py` in a browser.

### A column squeezed to a few pixels overflows nothing and overlaps nothing

- **What happens:** a `minmax(0, 1fr)` track gets what the other tracks
  leave. On the status page at 1440 px, the open alerts' since column took
  its one-line width (221 px) in a 668 px card and left the name 9 px:
  with `overflow-wrap: anywhere` every name broke one character a line.
  Wrapped text stays inside its box, so the overflow and overlap checks
  passed.
- **The fix:** the name has a floor (10em), and the since cell wraps
  where the row has no room for its one line.
- **Testing lesson:** a layout check needs a readability bound as well as
  overflow and overlap: no cell whose text takes two or more lines is
  narrower than 8ch, and the open alerts' name keeps 10em where columns
  are.
- **Where:** `gregoreo/query/adapters/http/static/shard.css` (`.rows.alerts`),
  `tests/test_page_boxes.py`.

### The point nearest the pointer is nearest on the screen, not by x

- **What happens:** the chart's line is decimated to the plot's pixel
  columns, and a column keeps up to four points (its first, last, lowest
  and highest). Picked by x alone, a pointer on any of them showed the
  column's earliest; `static/chart.js` picks the nearest by screen
  distance, x scaled to the box's width and y in px.
- **Why it is surprising:** with one point per column, x alone is right,
  and a test aiming at a vertex's x only passes.
- **Where:** `readout` in `gregoreo/query/adapters/http/static/chart.js`;
  `tests/test_chart_js.py` aims at a vertex's x and y.

### The point's label crossed a decision's word on a wide screen too

- **What happens:** a decision's sample is where a reader points most,
  and its word (`closed`, `fired`) is drawn right beside its dot, so a
  label placed by a fixed rule (right and above) lay on that word even
  at 1440 px, and on a phone over the y ticks and `> 0.9` as well. A halo
  per glyph did not help: two texts crossing read as one smear.
- **The fix:** the label lies on a backing in the panel's colour, inside
  the plot, at the place beside the dot that covers the fewest other
  texts and points of the line; only where every place covers a text are
  those hidden while the label shows.
- **Where:** `place` and `show` in `gregoreo/query/adapters/http/static/chart.js`;
  `tests/test_page_boxes.py` checks that no other shown text crosses the
  backing.

### The browser layout test runs one harness for its whole module

- **What happens:** `tests/test_page_boxes.py` lays out every page at
  every width in every view in one node harness, about 12 s alone. Beside
  a parallel test run it took over 120 s, the old limit, and the timeout
  errored all of the module's tests at once; killing node alone also left
  its headless Chrome running.
- **The fix:** the harness may take 600 s, a bound on a hang rather than
  a budget, and runs in a process group of its own, stopped whole on a
  timeout.
- **Testing lesson:** a fixture that serves many tests from one slow run
  turns one load spike into every test's error; bound it generously and
  leave no browser behind.
- **Where:** `laid_out_by_harness` in `tests/test_page_boxes.py`.

### A label on a hidden chart froze the tab

- **What happens:** a page draws its chart twice, for a wide screen and a
  phone, and shows one. A label said again on the hidden one (a zone
  switch says a shown label again) is measured in a box of width 0, so
  its room can be under 0; `wrapped()` then cut an empty word into empty
  pieces forever, and the tab froze.
- **The fix:** a word is cut only while it has characters, each piece at
  least one character (never half of a UTF-16 pair: an emoji cut between
  its two units drew as two replacement glyphs).
- **Where:** `wrapped` in `gregoreo/query/adapters/http/static/chart.js`;
  fuzzed by `tests/test_wrapped_fuzz.py` with rooms of 0, under 0 and NaN.

### Thinning the line dropped the decision's own sample

- **What happens:** the chart keeps four points per pixel column (first,
  lowest, highest, last). A decision's sample between a higher and a lower
  one in its column was dropped, though its marker, drawn from the fact,
  stayed: pointing at `fired` showed the sample beside it, with no decision.
  At a 15 s scrape that is an episode of about 8 hours on a phone; the
  board's episodes hold under 20 samples, so no page under test thinned.
- **The fix:** `decimate` keeps every decision's sample besides the four.
- **Where:** `decimate` in `gregoreo/query/application/svg.py`;
  `tests/test_chart_fidelity.py`.

### Two facts at one LSN gave a page two equal ids

- **What happens:** a fact row's id was `f-<lsn>`. One record can hold
  two facts of a check, as of a definition and an alert that went on under it (none does since ADR
  0089), so a check page held two `id="f-<lsn>"`: invalid
  HTML, and a link to that id reached the first only. The alert page's
  strip, drawn twice (wide and phone), also wrote every hatch's pattern
  id twice.
- **The fix:** a fact row's id is `f-<lsn>-<index>`, its place in its
  record (`page_parts.fact_id`); a link to the fact at an LSN targets
  index 0, and the live timeline's trim deletes by the full id. The
  alert page writes its hatches once, in an SVG of their own.
- **Where:** `gregoreo/query/application/page_parts.py`, `alert_page.py` (`_strips`);
  `tests/test_fact_ids.py` checks every id on every page is unique.

### A quarantine's fact is not always its audit write's first

- **What happens:** a check that raises is quarantined in a WAL record of
  its own, but the quarantine reaches the audit in the same write as the
  batch that raised it, after that batch's transitions. Its fact id is
  then `f-<quarantine lsn>-1` (or more), and a banner linking to `-0`
  named an id the check page does not hold.
- **The fix:** the board model reads each problem's fact's place from the
  view (`board.board_model`'s `_fact_place`: a quarantine among its check's facts, a
  failing delivery on the timeline), and the banner links to it.
- **Where:** `gregoreo/query/application/board.py`, `banners.problems_section`;
  `tests/test_fact_ids.py`.

### A failing delivery's banner can link off the status page

- **What happens:** the status page lists the shard timeline's newest
  `PAGE_ROWS` facts. While delivery fails, an operator retiring
  more hosts than that writes as many newer timeline facts (drops), and
  the failing delivery's row leaves the page; its banner's `#f-…` then
  named nothing there.
- **The fix:** the banner links to its row while the row is on the page,
  and to `/timeline?before=<its LSN + 1>#f-…` (the timeline's own page,
  which holds it however long the timeline grows) once it is not
  (`page_parts.timeline_place`, through `board.board_model`'s `_fact_place`). An alert's
  who knows card links to the same fact by the permalink alone
  (`/timeline?before=…#f-…`): its page is rendered once, nothing moves
  its link afterwards, and the status page's rule read at render time
  dangled once newer facts arrived. On a live page, new timeline rows during an
  open problem re-render the banners, so the link moves when the trim
  cuts the row (`fragments.delta_fragments`).
- **Where:** `gregoreo/query/application/board.py`, `timeline_html.timeline_from`,
  `query/adapters/http/query_http.py`; `tests/test_fact_ids.py`.

### The layout harness refuses a page without `main`

- **What happens:** under load, a browser layout run once measured a page
  before it was there: the harness waited for any `load` event, and the
  new tab's own `about:blank` could fire one after `Page.enable`. The
  test then got `"main": null` and failed on unpacking it, with no word
  of what had been loaded.
- **The fix:** the harness waits for the `load` of its own navigation
  (by its loader id), then for a complete document in the page, with no
  timer. Every page gregoreo serves has a `main`, so a page without one
  (an error page, an API answer) stops the run and names its URL.
- **Where:** `tests/js/layout_harness.js`; `tests/test_check_page_layout.py`.

### A lifecycle edge takes an index but is no fact row

- **What happens:** a sample's audit write holds a lifecycle edge
  (`PhaseEntry`) before the decisions it caused, and the edge takes an
  index in that write, but no row is built for it. A fact's `position.index`
  may therefore be above 0 with no visible fact before it, and a write of
  edges alone is an empty live delta, though the LSN moves. One entry of a
  kind that has rows is none either: the closing of a version by
  a definition.
- **Why:** edges come at sample rate; as rows they would bury a check's own
  facts. The series-phase fold shows them as lanes, on the read side, later.
- **Where:** `NOT_FACT_ROWS` in `gregoreo/query/application/facts.py`;
  `delta_text` in `gregoreo/query/application/live_shard.py`.

### `send_error` deletes a parameter it never uses

- **What happens:** the query server's `send_error` takes `explain` and
  starts with `del explain`, where other unused parameters in gregoreo are
  named with a leading underscore.
- **Why:** `send_error` overrides http.server's, whose callers may pass
  `explain` by keyword. Renamed `_explain`, the override would answer that
  call with a `TypeError` instead of a 4xx. The `del` tells the reader and
  the dead-code gate that it is unused on purpose.
- **Where:** `gregoreo/query/adapters/http/query_http.py`; ADR
  [0069](../../../docs/adr/0069-dead-code-is-a-gate.md) (amendment
  2026-12-22); `tests/test_stdlib_overrides.py`.
