// The stream's one script of our own, on the status page (application/fragments.py,
// `status_page`) and on an open episode's page (application/alert_page.py,
// `episode_page`), a file so the page's CSP allows no eval and no inline script.
//
// After any stream message, the stream's own URL moves to that message's id:
// a stream the SSE extension opens again (it does, once the browser gave one
// up) then starts where the page is, not where it was first rendered. The
// browser's own reconnects send Last-Event-ID, which the server prefers; a
// new EventSource has none, and without this it would resend what the page
// already holds (a timeline row prepended twice).
document.addEventListener("htmx:sseMessage", function (event) {
  var id = event.detail && event.detail.lastEventId;
  if (id) {
    document.body.setAttribute("sse-connect", "/events?after=" + encodeURIComponent(id));
  }
});

// The newer facts indicator, on an open episode's page: a delta that names a
// fact of the page's episode shows "newer facts · reload" (#newer-facts,
// hidden until then, naming its episode by its check, `data-check`, and its
// group key, `data-group`). Each fact of a delta is a marker
// (application/fragments.py, `_fact_marker`): its check (`data-fact-check`)
// and, for a fact of one episode, its group key (`data-fact-group`). A
// marker of the page's check is the page's when it names the page's group,
// or no group at all: a removal or a quarantine is a fact of every episode
// of its check. Matched on the check alone, a per-host check's page lit for
// every host's fact, within seconds on a check with many series.
//
// Nothing else on the page changes: every card stays as of the LSN its
// header names. The page listens by `hx-trigger="sse:delta"` (alert_page.py), so
// the SSE extension hands the message to no swap, only to this listener. Once
// shown it stays shown: the page is out of date until reloaded. Values are
// compared whole, decoded from the attribute as the server escaped them
// (html.escape), so a check "hot" never matches "hotter". Read with regular
// expressions, not parsed into a document: the delta's markup is the
// server's, and the markers are all this needs. Only `delta`: a `reader`
// message carries no fact.
var ENTITIES = { "&amp;": "&", "&lt;": "<", "&gt;": ">", "&quot;": "\"", "&#x27;": "'" };

function decoded(value) {
  return value.replace(/&(?:amp|lt|gt|quot|#x27);/g, function (entity) {
    return ENTITIES[entity];
  });
}

function factEpisodes(data) {
  var found = /<i hidden data-fact-check="([^"]*)"(?: data-fact-group="([^"]*)")?>/g;
  var facts = [];
  var match;
  while ((match = found.exec(data))) {
    facts.push({ check: decoded(match[1]), group: match[2] === undefined ? null : decoded(match[2]) });
  }
  return facts;
}

document.addEventListener("htmx:sseMessage", function (event) {
  var indicator = document.getElementById("newer-facts");
  if (!indicator || event.detail.type !== "delta") {
    return;
  }
  var check = indicator.getAttribute("data-check");
  var group = indicator.getAttribute("data-group");
  var ours = factEpisodes(event.detail.data).some(function (fact) {
    return fact.check === check && (fact.group === null || fact.group === group);
  });
  if (ours) {
    indicator.hidden = false;
  }
});

// An older page of the timeline (/fragments/timeline?before=N) says which
// `before` it answers (`data-before`). While it is in flight, a delta that
// trims the live list resets the older rows and the button
// (fragments.py, `_timeline_delta`); the answer, swapped anyway, would sit
// below the rows trimmed in between (a gap) or repeat ids. So an answer
// whose `before` is not what the page's "older facts" button asks for now,
// or that finds no button, is dropped, and a reader asks again: the rule
// tests/page_tools.py, `arrive_older`, holds the server's side to.
//
// Why the listener goes on the request's target and not on document: htmx
// fires `htmx:beforeSwap` on the target (#timeline-more as it was when
// asked), and once a delta replaced it, that element is out of the document,
// so its events no longer bubble to document. `htmx:beforeRequest` fires
// while it is still in, so the listener is added there.
//
// Why it is also taken off at `htmx:afterRequest`: htmx fires no
// `htmx:beforeSwap` for a request that errs, is aborted or times out, so a
// `{ once: true }` listener alone stays on the target, one per failed click,
// for as long as the element lives (the button is shown until a delta
// replaces it). It would decide nothing wrong, since it reads the document
// as it is when an answer arrives, but a later answer's swap would run
// every one left, and the page would grow with each failure. htmx fires
// `htmx:afterRequest` for every request's end, success or not, after
// `htmx:beforeSwap` when there is one; so the listener lives exactly as
// long as its request. Each request removes its own handler only: a request
// still in flight on another `#timeline-more` keeps its listener. Options
// were the `{ once }` listener alone (the leak), an AbortController per
// request (the same, with one more object) or this.
//
// An answer that is current but whose target was rendered again (a reset)
// goes to the button shown, by id.
// Options were a document listener (misses exactly the race it is for),
// re-requesting the stale page (the button already asks for the right one)
// or the server answering by the page's position (an older page is a plain
// GET; the server knows nothing of what the page holds).
function staleOlderPage(response) {
  var carried = /\bdata-before="(\d+)"/.exec(response || "");
  if (!carried) {
    return false;
  }
  var button = document.querySelector("#timeline-more [hx-get]");
  var asks = button && /[?&]before=(\d+)/.exec(button.getAttribute("hx-get"));
  return !asks || asks[1] !== carried[1];
}

document.addEventListener("htmx:beforeRequest", function (event) {
  var target = event.detail && event.detail.target;
  if (!target || target.id !== "timeline-more") {
    return;
  }
  var onSwap = function (swap) {
    if (staleOlderPage(swap.detail.serverResponse)) {
      swap.detail.shouldSwap = false;
    } else if (!target.isConnected) {
      // Not stale, but the button was rendered again meanwhile (a reset
      // that left it asking for the same page): the answer replaces the
      // button shown, by id, as the page's contract has it, not the one
      // gone (which would leave the shown one asking for rows already in).
      swap.detail.target = document.getElementById("timeline-more");
    }
  };
  target.addEventListener("htmx:beforeSwap", onSwap, { once: true });
  target.addEventListener("htmx:afterRequest", function () {
    target.removeEventListener("htmx:beforeSwap", onSwap, { once: true });
  }, { once: true });
});

// What a delta changed, marked for a moment (`data-changed`, which the
// stylesheet flashes): a row of the board (`data-key`: a banner, a check, an
// open alert) whose words differ from the ones it replaced, or that is new.
// The rows are compared by text, section by section, around each
// out-of-band swap; a row of a section no delta touched is not looked at.
// Nothing is marked on load: a fresh page has no "before". Under reduced
// motion nothing is marked, and no timer runs. Options were the server
// marking what changed (a delta then differs from a fresh render, which the
// page's equivalence test forbids) or no mark at all (a number that changes
// in a dense table goes unseen).
var CHANGED_MS = 1200;
var shownBefore = {};

function stillPage() {
  return matchMedia("(prefers-reduced-motion: reduce)").matches;
}

// A keyed row's view-transition-name, from its key: the same key, the same
// name, so the browser moves the row from its old place to its new one when
// a swap replaces it (`match-element` pairs an element with itself only).
// Keys hold anything a label can (`/`, `<`, a 200-character host), and a name
// must be a CSS identifier: so the name is a hash of the key, 32-bit
// FNV-1a, written in base 36. Options were escaping the key (CSS.escape:
// keys a hundred characters long are names a hundred characters long) or
// this. The cost: two keys of one page that hash alike share a name, and
// the browser skips that swap's transition (the page still swaps right);
// with a few dozen rows, about one page in ten million.
function fnv(text) {
  var hash = 2166136261;
  for (var i = 0; i < text.length; i++) {
    hash ^= text.charCodeAt(i);
    hash = Math.imul(hash, 16777619) >>> 0;
  }
  return hash.toString(36);
}

function nameRows(root) {
  Array.prototype.forEach.call(root.querySelectorAll("[data-key]"), function (row) {
    var key = row.getAttribute("data-key");
    row.style.viewTransitionName = "k-" + fnv(key);
  });
}

// The script is deferred: the rows are all in by DOMContentLoaded.
document.addEventListener("DOMContentLoaded", function () {
  nameRows(document);
});

document.addEventListener("htmx:oobBeforeSwap", function (event) {
  var target = event.detail && event.detail.target;
  if (!target || !target.id) {
    return;
  }
  var rows = {};
  Array.prototype.forEach.call(target.querySelectorAll("[data-key]"), function (row) {
    rows[row.getAttribute("data-key")] = row.textContent;
  });
  shownBefore[target.id] = rows;
});

document.addEventListener("htmx:oobAfterSwap", function () {
  var still = stillPage();
  Object.keys(shownBefore).forEach(function (id) {
    var section = document.getElementById(id);
    var rows = shownBefore[id];
    if (!section) {
      return;
    }
    nameRows(section);
    Array.prototype.forEach.call(section.querySelectorAll("[data-key]"), function (row) {
      if (still || rows[row.getAttribute("data-key")] === row.textContent) {
        return;
      }
      row.setAttribute("data-changed", "");
      setTimeout(function () {
        row.removeAttribute("data-changed");
      }, CHANGED_MS);
    });
  });
  shownBefore = {};
});
