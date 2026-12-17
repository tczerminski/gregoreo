# 60. A browser replay demo on GitHub Pages

- Status: Accepted (direction; not implemented yet)
- Date: 2026-12-17
- Builds on: [0005](0005-data-time-in-checks.md) (decisions read no
  clock), [0045](0045-query-process-and-explain.md) (the explorer and its
  renderers), [0048](0048-domain-driven-design.md) (a pure domain, the
  standard library only)

## Context

gregoreo's claim is that every alert can be replayed and explained. The
strongest way to show it is to let a reader do it: open a page, watch a
recorded run replay, and click any alert to see why it fired, with
nothing to install. The docker demo, planned, shows the same scenario,
but it needs a machine with Docker and someone willing to start it.

GitHub Pages, where such a page would live beside the repository,
serves only static files: no process runs on the server side, so
neither `ingest` nor `query` can run there.

Two properties make a static page possible:

- **The core is standard library only, and its domain is pure** (ADR
  0048). The domain does no I/O and reads no clock; the application
  layer never imports the infrastructure, which holds the files, sockets
  and HTTP. So the domain and the application can run wherever Python
  runs, a browser included, under Pyodide (CPython compiled to
  WebAssembly), given a medium to read from.
- **Decisions read no clock** (ADR 0005, ADR 0044 "Decision 5"). A
  decision is a function of the log's records alone. A recorded run
  replayed later, anywhere, is the same function of the same inputs, so
  it makes the same decisions.

## Options

1. **A static snapshot export.** Render the explorer's pages for a
   recorded run once, at build time, and publish the HTML. Simple, and no
   Python in the browser. But it shows a finished run, not a replay, and
   nothing on the page is computed in front of the reader.
2. **A hosted live server.** Run `ingest` and `query` somewhere public.
   Rejected for now: `ingest` has no authentication yet, and a public
   writer is an open door.
3. **The core under Pyodide in the reader's browser, replaying a
   recorded WAL (chosen).** No server, and the reader watches the real
   code make the real decisions.

## Decision

Decided: option 3.

- **The pure core runs under Pyodide in the reader's browser.** It
  replays a recorded WAL, the docker demo's scenario, record by record,
  and renders the explorer with the same application renderers `query`
  uses. There is no server: the page, Pyodide, gregoreo's core and the
  recorded WAL are static files on GitHub Pages.
- **It is faithful because decisions read no clock.** The recorded run
  and the replay in the browser are the same function of the same
  inputs, so the browser shows the decisions the live run made, not an
  imitation of them.
- **A second entry point, beside `main`.** Pyodide reports `sys.platform`
  as `"emscripten"`, and `main` refuses every platform but Linux (ADR
  0052). The demo therefore has its own entry point that assembles the
  core itself: a medium over the recorded bytes, the replay, and the
  renderers. It is an addition, not an exception: the store and `ingest`
  stay Linux only, and the browser never writes a log.
- **The order: right after the docker demo**, which provides the
  scenario to record.

Option 1 is kept as the fallback if a page is needed before the Pyodide
demo exists.

## Consequences

- The demo is a second composition root, and a test must keep it
  working: one that runs it outside a browser over the same recorded WAL
  and compares its pages with `query`'s.
- The layering becomes visible to readers: an import of a library
  outside the standard library, or of the infrastructure, in the domain
  or application layers would break the page.
- The recorded WAL is a file published with the site. It is in the
  current WAL format, and a change of that format (ADR 0036) means
  recording it again.
- How large Pyodide and the recording are, and how long the page takes
  to start, is not measured.
- Nothing here is built.
