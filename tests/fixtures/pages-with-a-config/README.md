# What `query` and `explain` gave when they read a config

Pages, answers and `explain` of one shard, from cee81750. That version took the definitions of the checks from
`--config`; its log held none. `tests/test_definitions_from_the_log.py` compares byte for byte: where the log holds the
definitions that the config held, no page of an alert that ran under one definition looks different. The files are the output of a version, not a statement that
it was right. The tests of each page say that.

One thing was taken out of the files by hand since: `"source":"config",` of each definition, and " · definition from the
config" of each tooltip. No definition is from a config any more, and nothing says where one is from.

The rest of what `make.py` writes is not kept. A definition is a fact of its check: a row of the check's page and of the
alert that is open across it. cee81750 had a row for the config in its place. So the pages of the checks, of the alert of
`hot` on host a and of the shard changed on purpose, and their files were deleted.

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

## What was moved since

A log no longer has a config, so what follows one lies closer to the log's beginning. The LSNs and the places in the audit
that the files name were moved by arithmetic, not by an output of the version under test:

- A config's record was 101 bytes: 17 of header and 84 of payload (an empty hash of 2, a time of 8, a count of 4, and
  the identities of `hot`, `minute` and `slow`, 22, 25 and 23 with their lengths). The first snapshot had a flag byte for
  it. So 102 bytes less after the first config, and 203 less after the second, at LSN 2156.
- Its write in the audit was 115 bytes: 17 of header, 1 of flag, 13 before the payload, and the payload. So a place is 115
  less after the first, and 230 less after the second.

Then a definition's record became one of a bundle's facts, which is longer: 17 bytes of header, 8 of time and 4 of
count, then 1 of kind, 1 of signature, 2 of length and the canonical JSON. That is 5 bytes more than before, and 13
more where the definition replaces another, whose distance it has. So the LSNs are 15 more after the first three
definitions, and 28 more after the second `hot`. The audit's writes did not change, nor did the places in it.

Then a snapshot began to say the newest end, 8 bytes, and the log begins with a snapshot: every LSN is 8 more. A
definition's write in the audit says the LSN of the one it replaced, 8 bytes: a place after the second `hot` is 8 more.

Then the definitions that one start writes began to share a record, and a write of the audit. The log's first three do:
the second and the third have no header, time and count of their own, 29 bytes each, so every LSN after them is 58 less.
In the audit they have no header and flag of their own, 18 bytes each: a place after them is 36 less. The second `hot`
is alone in its start, and nothing about it changed.

Then a definition began to close the alert that it finds open, where before the alert went on under it. The second `hot`
closes the alert on host a, and the 0.85 after it opens another. So nobody is told of an alert at the definition: its
delivery is 87 bytes less, and its write in the audit 60 less, which is an alert's entry there. The 0.85 decides two
things more, in 97 bytes of its record and 194 of its write, and its delivery tells of one alert more, 87. So an LSN
after the second `hot`'s delivery is 87 less, after the record of the 0.85 it is 10 more, and after its delivery 97
more; a place in the audit is 147 less, then 47 more, then 134 more. The decision of `minute` on the 0.85 is the fourth
entry of its write, where it was the second. The writer reads the clock once
more too, for that delivery, and its clock is a second further at each reading: every delivery after it is a second
later.

An answer about an alert has the one definition it opened under, `definition`, with the LSN of its fact, in the place of
a map with that one definition in it. The three `alert-*.json` were changed so by hand: the LSNs are those of the
definitions in the log, 380, 569 and 1846. `explain hot` lists two alerts of host a where it listed one, so its file was
deleted.

Then a snapshot no longer counted the checks whose alerts were closed, 4 bytes, and the log begins with a snapshot:
every LSN is 4 less. The places in the audit did not change.

## When a page changes on purpose

Then these files are no longer what the pages should be, and the comparison has done its work for that page. Delete the
file of that page here; `tests/definition_pages.py` goes on asking for the page, which other tests compare between two
readers. Never write the output of the changed version over it: the test would then compare the code with itself.
