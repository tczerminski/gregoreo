// Every page's times in the zone the reader chose: local (the default) or UTC,
// always labelled, the other zone in each time's tooltip.
//
// The server renders every time in UTC, labelled (`10:40:00 UTC data`, its
// ISO in `datetime`): a stream's delta is one render for every reader, and a
// page with no script must read right. This script says each time again in
// the chosen zone, from `datetime`, and nothing else: no markup is written,
// only text and attributes. The choice is kept in localStorage
// (`gregoreo.zone`); only `utc` means UTC, so anything else (nothing kept,
// another version's value, storage refused) is local.
//
// What it says:
// - a moment (`time[datetime$="Z"]`): `HH:MM:SS <zone> <clock>`, its day
//   first where that is not the page's day (its newest sample's), its
//   tooltip the other zone, whole, then the server's words after
//   its time;
// - the chart's last-sample label (`[data-last-sample]`, its moment in
//   `data-said`): `last sample HH:MM:SS <zone> data`, its day where that
//   is not the page's, as a moment's, on a line above;
// - the chart's axis ticks (`g.x-tick`): each label again by the server's
//   rule over the times they say (`data-said`), the date where the chosen
//   zone's day changes, the last ending in "data"; each tooltip every time
//   it stands for, in the other zone (the server reserved room for any
//   zone's labels, application/chart_text.py);
// - the axis' zone (`[data-zone-at]`), the zone's label at that moment;
// - the chart's point label, through `gregoreoZone.moment` and `.day`, which
//   static/chart.js asks whenever it writes one (so either script may load
//   first); a switch is announced (`gregoreo:zone` on the document), so a
//   label shown is said again at once.
//
// A local zone's label is its offset at that moment (`UTC+01:00`, and
// `UTC+02:00` in summer), from Date's own offset for the moment: one zone
// name (Europe/Warsaw) would hide which offset a time was said in. An age
// (`datetime="PT…S"`) has no zone and is left as served.
"use strict";

(function () {
  const KEY = "gregoreo.zone";
  const MOMENTS = 'time[datetime$="Z"]';

  function kept() {
    try {
      return window.localStorage.getItem(KEY) === "utc" ? "utc" : "local";
    } catch (refused) {
      return "local";
    }
  }

  let chosen = kept();

  function pad(n) {
    return String(n).padStart(2, "0");
  }

  // A moment in `zone`: its day, its time of day and the zone's label.
  function said(ms, zone) {
    const offset = zone === "utc" ? 0 : -new Date(ms).getTimezoneOffset();
    const iso = new Date(ms + offset * 60000).toISOString();
    let label = "UTC";
    if (zone !== "utc") {
      const minutes = Math.abs(offset);
      label += (offset < 0 ? "-" : "+") + pad(Math.floor(minutes / 60)) + ":" + pad(minutes % 60);
    }
    return { day: iso.slice(0, 10), time: iso.slice(11, 19), label };
  }

  function other() {
    return chosen === "utc" ? "local" : "utc";
  }

  function whole(ms) {
    const at = said(ms, other());
    return at.day + " " + at.time + " " + at.label;
  }

  function moment(ms) {
    const at = said(ms, chosen);
    return at.time + " " + at.label;
  }

  function day(ms) {
    return said(ms, chosen).day;
  }

  // The page's day, in the chosen zone: that of the log's newest sample
  // (the body's `data-newest`, the server's "as of"), or none on a page that
  // does not say it. `10:42:45 UTC data` beside an alert that has fired for
  // 400 days read as today; a moment off the page's day says its day. One
  // day for both clocks: a live log's data time is the wall's, and a wall
  // moment off it (a config applied before a backfill) is as far from
  // today as a sample would be.
  function today() {
    const newest = document.body.getAttribute("data-newest");
    return newest === null ? null : said(Number(newest), chosen).day;
  }

  function sayMoment(time, day) {
    const ms = Date.parse(time.getAttribute("datetime"));
    const clock = time.getAttribute("data-clock");
    const at = said(ms, chosen);
    const dated = day !== null && at.day !== day;
    time.classList.toggle("dated", dated);
    const text = Array.from(time.childNodes).filter((n) => n.nodeType === 3).pop();
    text.textContent = (dated ? at.day + " " : "") + at.time + " " + at.label + " " + clock;
    // The server's words after the time ("data clock: …") are kept: a
    // tooltip already said once has the same shape.
    const title = time.getAttribute("title");
    time.setAttribute("title", whole(ms) + title.slice(title.indexOf(" · ")));
  }

  function sayAxis(svg) {
    const ticks = Array.from(svg.querySelectorAll("g.x-tick"));
    let day = null;
    ticks.forEach((tick, i) => {
      const at = said(Number(tick.getAttribute("data-said")), chosen);
      let label = at.day === day ? at.time : at.day + " " + at.time;
      if (i === ticks.length - 1) label += " data";
      day = at.day;
      tick.querySelector("text").textContent = label;
      const times = tick.getAttribute("data-times").split(" ").map(Number);
      tick.querySelector("title").textContent =
        "data time, the samples' own clock: " + times.map(whole).join(", ");
    });
  }

  // Every time under `root`, `root` itself included (htmx:load names the
  // element it put in).
  function say(root) {
    const all = (selector) => {
      const found = Array.from(root.querySelectorAll(selector));
      return root.matches && root.matches(selector) ? [root, ...found] : found;
    };
    const day = today();
    for (const time of all(MOMENTS)) sayMoment(time, day);
    all("svg.chart").forEach(sayAxis);
    for (const last of all("[data-last-sample]")) {
      const ms = Number(last.getAttribute("data-said"));
      const at = said(ms, chosen);
      if (day === null || at.day === day) {
        last.textContent = "last sample " + moment(ms) + " data";
        continue;
      }
      // Its day on a line above: on one line, the label is wider than a
      // phone's plot (application/svg.py, `_no_samples`, which reserved
      // both lines). Each line its own chunk, centred where the label is.
      last.textContent = "";
      const lines = [["last sample " + at.day + " ", "-1.2em"], [moment(ms) + " data", "1.2em"]];
      for (const [words, dy] of lines) {
        const line = document.createElementNS("http://www.w3.org/2000/svg", "tspan");
        line.setAttribute("x", last.getAttribute("x"));
        line.setAttribute("dx", last.getAttribute("dx"));
        line.setAttribute("dy", dy);
        line.textContent = words;
        last.appendChild(line);
      }
    }
    for (const zone of all("[data-zone-at]")) {
      zone.textContent = said(Number(zone.getAttribute("data-zone-at")), chosen).label;
    }
  }

  function press(group) {
    for (const button of group.querySelectorAll("button[value]")) {
      button.setAttribute("aria-pressed", String(button.value === chosen));
    }
  }

  window.gregoreoZone = { moment, day };

  const group = document.querySelector('[role="group"].zone');
  group.removeAttribute("hidden");
  press(group);
  group.addEventListener("click", (event) => {
    const button = event.target.closest("button[value]");
    if (!button || button.value === chosen) return;
    chosen = button.value;
    try {
      window.localStorage.setItem(KEY, chosen);
    } catch (refused) {
      // Storage refused: the page switches, and the next load is local.
    }
    press(group);
    say(document);
    document.dispatchEvent(new CustomEvent("gregoreo:zone"));
  });
  document.addEventListener("htmx:load", (event) => say(event.detail.elt));
  say(document);
})();
