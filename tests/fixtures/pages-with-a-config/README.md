# What `query` and `explain` gave when they read a config

Every page, answer and `explain` of one shard, from cee81750. That version took the definitions of the checks from
`--config`; its log held none. `tests/test_definitions_from_the_log.py` compares byte for byte: where the log holds the
definitions that the config held, no page looks different. The files are the output of a version, not a statement that
it was right. The tests of each page say that.

Two parts of one page are not compared, both of `alert-hot-a.html`. That alert was opened under `threshold 0.9` and
closed under `threshold 0.8`. The file is still the output of cee81750, faults included; the rest of the page is
compared, and the tests say by hand what is in the place of each part.

- The resolving diagram. cee81750 drew both diagrams by the rule that opened the alert. So the stored one says
  "threshold 0.9" and resolves at 0.85, a sample at which the audit has no decision. Drawn by the rule that closed the
  alert, it resolves at 0.2, at LSN 2761, as `closed` in `alert-hot-a.json` says.
- The threshold lines of the chart, and the strip under it. cee81750 placed the change to 0.8 at the opening, the
  decision before it. The change was made 75 s later, at the last sample there was, as its own transition in
  `alert-hot-a.json` says (LSN 2156, cause `config`).

`tests/definition_pages.py` writes the shard (`written`) and asks for the answers (`pages`, `EXPLAINED`). The `?v=` of
each static file is cut to `?v=`.

## How it was made

At the root of a checkout of cee81750, in its `dev` container, with `tests/definition_pages.py` copied in:
`python make.py OUT`, where `make.py` is the script below.

That version has no fact for a definition, and an LSN is a place in the log. So in the place of each definition its log
holds a sample of a series that no check watches, with a label padded until the record is as long as the definition's:
17 bytes of header, 1 of signature, 8 of time, 2 of length and the canonical JSON. The definition's write in the audit
is longer than that record by 14 bytes (17 of header, 1 of flag and 13 before the payload, less the record's own 17),
and the place of an audit write is in the pages too. `Moved` adds those bytes to the place of each later write.

Its snapshots have no section for definitions either. An empty one is a count of 4 bytes, and the log begins with a
snapshot: the first of those samples is 4 bytes longer, so that every LSN after it is the one of a log with the section.

The entry of a removed check has had its time since the audit's format 4: 8 bytes, which `Moved` adds to the place of
each write after one.

```python
import json, sys, tempfile
from pathlib import Path

from gregoreo.facts.domain import Labels, SampleAppended, SeriesDefined
from gregoreo.facts.domain.audit import CheckRemovedEntry
from gregoreo.facts.domain.series import Sample, SeriesId
from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from gregoreo.query import open_series_cache
from gregoreo.query.adapters.cli import explain_cli
from gregoreo.query.application.evidence import check as check_answer, evidence
from gregoreo.query.application.explorer import Explorer
from gregoreo.query.application.fragments import page_renderers
from gregoreo.query.application.live_shard import LiveShard
from tests.board_store import minute, slow
from tests.definition_pages import EXPLAINED, KEY_A, pages, written
from tests.explain_store import hot, shard_config

HEADER = 17
in_place = []  # (LSN, bytes of the audit's write) of each definition


def unwatched(data, check):
    """A sample as long as the definition of `check`, in its place."""
    definition = json.dumps(check.definition(), sort_keys=True, separators=(",", ":"))
    size, number = HEADER + 1 + 8 + 2 + len(definition), len(in_place) + 1
    series = SeriesId(1000 * number)

    def encoded(pad):
        labels = Labels.of({"__name__": f"unwatched{number}", "pad": "x" * pad})
        return LogWriter.encode(
            [SeriesDefined(series, labels), SampleAppended(series, Sample(1, 0.0))]
        )

    data.mkdir(exist_ok=True)
    with DiskMedium(data, base_of) as medium:
        log = LogWriter(medium)
        list(log.recover()[1])
        log.finish_recovery()
        section = 4 if number == 1 else 0
        padded = map(encoded, range(1, 200))
        [sample] = [e for e in padded if HEADER + len(e.data) == size + section]
        [(_, lsns)] = log.append_encoded([sample])
        log.audit([])
        log.close()
    in_place.append((lsns[0] - HEADER, size + 14))


class Moved(AuditFollower):
    def poll(self, max_writes=None):
        entries = super().poll(max_writes)
        in_place.extend((e.lsn, 8) for e in entries if isinstance(e, CheckRemovedEntry))
        self.last_offsets = [
            offset + sum(size for lsn, size in in_place if lsn < entry.lsn)
            for entry, offset in zip(entries, self.last_offsets, strict=True)
        ]
        return entries


out = Path(sys.argv[1])
with tempfile.TemporaryDirectory() as scratch:
    data = Path(scratch) / "data"
    written(data, unwatched)
    with DiskMedium(data, base_of, read_only=True) as medium, open_series_cache(data) as cache:
        explorer = Explorer(Moved(medium), shard_config(hot(), hot(0.8), minute(), slow()))
        renderers = page_renderers(explorer.definition, lambda: live.newest(), lambda: live.overdue)
        live = LiveShard(explorer, cache, **renderers)
        while live.tick():
            pass
        for name, text in pages(live).items():
            (out / name).write_text(text)
        for name, (check, *options) in EXPLAINED.items():
            if "--group" in options:
                [episode] = [e for e in explorer.view.episodes(check) if e.group_key == KEY_A]
                answer = evidence(
                    explorer.view, check, KEY_A, episode.opening_lsn, explorer.definition
                )
                text = explain_cli.episode(answer)
            else:
                answer = check_answer(explorer.view, check, explorer.definition)
                text = explain_cli.listing(answer)
            text = explain_cli.as_json(answer) if "--json" in options else text
            (out / name).write_text(text + "\n")
```

## When a page changes on purpose

Then these files are no longer what the pages should be, and the comparison has done its work for that page. Delete the
file of that page here and its line in `tests/definition_pages.py`. Never write the output of the changed version over
it: the test would then compare the code with itself.
