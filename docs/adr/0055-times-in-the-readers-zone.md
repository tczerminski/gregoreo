# 55. Times in the reader's zone: the server says UTC, the page says it again

- Status: Accepted
- Date: 2026-12-16
- Refines: ADR 0045 (the explorer's pages)

## Context

Every time on the explorer's pages was UTC, and nothing on screen said so.
A reader in Warsaw who saw `10:40:00 data` took it for local time, an hour
off. The data clock (a sample's own time) and the wall clock (the writer's)
were already labelled; the zone was not.

Two constraints come from the pages as ADR 0045 built them:

- **A delta is one render for every reader.** The status page is patched
  by the stream's deltas (`delta_fragments`), rendered once and sent to
  every page that follows the stream. A delta must equal the page's own
  render byte for byte.
- **A page with no script reads right.** The pages are server-rendered
  HTML; a script only adds to them (the chart's readout, the marble
  replay).

## Options

1. **The server renders in the reader's zone**, from a cookie or a query
   parameter. Cost: a delta no longer fits every reader, so the stream
   renders per reader or per zone; a page cached or shared says another
   reader's zone.
2. **UTC everywhere, labelled.** Simple and exact. Cost: every reader
   converts in their head, and the page's times do not match the clock on
   the wall.
3. **The server renders UTC, labelled; a script says each time again in
   the reader's zone** (this). Cost: a reader with no script sees UTC,
   labelled; a second rule for the axis' labels lives in the script.

## Decision

- **The server says UTC, labelled.** Every moment is
  `<time datetime="…Z">HH:MM:SS UTC <clock></time>`, its ISO time first in
  its title, on every page and in every delta. An age (`PT…S`) has no
  zone and says none.
- **The script says it again.** `static/zone.js`, on every page, says each
  moment in the chosen zone: `HH:MM:SS <zone> <clock>`, the zone `UTC` or
  the reader's offset at that moment (`UTC+01:00`, `UTC+02:00` in
  summer), and the other zone in its tooltip, whole. A local zone is named
  by its offset, not its name: Europe/Warsaw would hide which offset a
  time was said in. What the stream adds is said again on `htmx:load`.
- **A moment off the page's day says its day.** The page's day is that of
  the log's newest sample (the body's `data-newest`), in the chosen zone;
  a moment on another day, on either clock, is said
  `YYYY-MM-DD HH:MM:SS <zone> <clock>` and may wrap between its words.
  `10:42:45 UTC data` beside an alert that has fired for 400 days read as
  today. One day for both clocks: a live log's data time is the wall's.
  A page that does not say its newest sample dates nothing.
- **The zone toggle.** A `local | UTC` group of two buttons at the end of
  every page's header bar, `aria-pressed` on the chosen one. The server
  renders it `hidden` (no script, nothing to switch); the script shows
  it. The choice is kept in localStorage (`gregoreo.zone`): only `utc`
  means UTC, so anything else, storage refused included, is local.
- **The chart follows the toggle.** Each axis tick carries `data-said`,
  the time its label says, and the script writes each label again by the
  server's rule in the chosen zone, the date where that zone's day
  changes. The chart's "last sample" label carries its moment too
  (`data-said`) and is said again, its room the widest zone label's: it
  said UTC, unlabelled, on a page in local time. Off the page's day it
  says its day too, by the same rule as every moment, on a line above
  (`last sample 2024-12-12` over `10:47:30 UTC+14:00 data`): on one line
  it is 46 characters, 304 px, wider than a 320 px phone's plot (251 px).
  The server reserves both lines. The chart's point label
  (`static/chart.js`) asks the script for
  the time and the day, so either may load first; alone, it says UTC. A
  switch is announced (`gregoreo:zone`), and a label shown is said again. A page whose h1
  says 11:40 local while its axis says 10:40 for the same FIRED would
  tell two stories.
- **The server reserves the room.** A label gains a date where the chosen
  zone's day changes though UTC's does not (23:30 UTC is the next day in
  Warsaw). The server places every label, so each label's room is its
  widest form in any zone, −12:00 to +14:00 by quarter hours
  (`chart_text._labels`).
- **The axis says its zone once, under the chart** (`[data-zone-at]`),
  not on its last label: in the 3-second case a phone's one label has
  room for 26 characters, and `2024-12-12 10:40:03 data UTC+01:00` is 34.

## Consequences

- A delta stays one render; a page with no script says UTC, labelled.
- Ticks merge a little more often, for the room a date may take; every
  time is still in its tooltip.
- **On a chart that spans a DST change** the axis' zone label is the
  offset at the chart's start, so its later half is labelled with the
  earlier offset. Each tick's tooltip, per moment, stays right. Charts
  span minutes, so the case is rare.
- The axis rule is written twice, in Python (`chart_text._labels`) and in
  the script (`sayAxis`); tests hold both to one oracle.
