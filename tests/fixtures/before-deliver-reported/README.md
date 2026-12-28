# A shard written by another revision

`config/` was written on 2026-12-26. `data/` was written on 2026-12-28 by cfa40f3c, the first revision whose snapshots,
of version 11, have no count of closed checks. The one of an older version, of c19f98bd, is
`tests/fixtures/snapshot-v9/`, which is refused.
The `deliver` of `data/` found no room for its first line and ended, and nobody started it again. So four notifications are owed
and the delivery problem is open. Each format is there: the WAL with its snapshots (version 11), three `.col` files (1),
the catalog and the audit (7). The check's definition is a fact of the log, and in the snapshots.
That revision read it from a file of `config/`, which is not there any more, as no revision reads one now:

```json
{
  "type": "threshold",
  "name": "hot",
  "matcher": {
    "__name__": "temp"
  },
  "threshold": 0.9,
  "independent_by": [
    "host"
  ]
}
```

`tests/test_directory_of_the_release_before.py` serves a copy of it. When a format's version is raised, that test fails
on purpose, as no reader of an older one is kept (ADR 0042). Then replace `data/` by one that the first revision with the
new version writes.

## How it was made

40 requests to the gateway, `POST /api/v1/import/prometheus`, 15 s of sample time apart. Each has one sample of each
host, in the order `a`, `b`, `c`: the LSNs in the test follow from it. The body of the first, and of each later one
(with its own time):

```text
temp{host="a"} 0.95 1798243200000
temp{host="b"} 0.95 1798243200000
temp{host="c"} 0.95 1798243200000
```

```text
temp{host="a"} 0.5 1798243215000
temp{host="b"} 0.95 1798243215000
temp{host="c"} 0.95 1798243215000
```

`deliver` runs once, between the first request and the second, and reports why it ended.

The steps, in Python, at the root of a checkout of that revision, in its `dev` container, with `config/` copied to
`/tmp/shard/config`. They leave `/tmp/shard/data`:

```python
import json, signal, subprocess, sys, time, urllib.request
from pathlib import Path

START = 1798243200000  # 2026-12-26T00:00:00Z
shard, gregoreo = Path("/tmp/shard"), [sys.executable, "-m", "gregoreo"]
(shard / "data").mkdir()

where = ["--config", shard / "config", "--data", shard / "data"]
ingest = subprocess.Popen([*gregoreo, "ingest", *where, "--socket", "/tmp/port"])
while not Path("/tmp/port").exists():
    time.sleep(0.05)
gateway = subprocess.Popen([*gregoreo, "gateway", "--socket", "/tmp/port", "--port", "18001"])
time.sleep(1)


def problem():
    """What `ingest` says is wrong: it answers 503 while something is."""
    try:
        urllib.request.urlopen("http://127.0.0.1:18001/status")
    except urllib.error.HTTPError as error:
        return [row["kind"] for row in json.loads(error.read())["problems"]]


for n in range(40):
    values = {"a": 0.95 if n == 0 else 0.5, "b": 0.95, "c": 0.95}
    lines = [f'temp{{host="{host}"}} {value} {START + n * 15000}' for host, value in values.items()]
    url = "http://127.0.0.1:18001/api/v1/import/prometheus"
    urllib.request.urlopen(urllib.request.Request(url, data="\n".join(lines).encode()))
    if n == 0:  # `deliver` finds no room for its first line, and ends
        full = ["--data", shard / "data", "--socket", "/tmp/port", "--journal", "/dev/full"]
        assert subprocess.run([*gregoreo, "deliver", *full]).returncode == 70
        assert problem() == ["delivery_failed"]
while len(list((shard / "data" / "wal").glob("*.seg"))) > 2:  # three of five are compacted
    time.sleep(0.05)

for process in (gateway, ingest):  # in this order
    process.send_signal(signal.SIGTERM)
    assert process.wait(20) == 0
```

## What changes with a new one

- The check is reported through the port once `ingest` listens, before the first request: `report` in
  `tests/bundling.py` does it, given the socket, the data directory and the check above.
- `START`, here and in the test. The samples must lie near the wall clock of the day it is made: `ingest` refuses one
  more than 10 minutes ahead of it (`future_margin`) or older than the retention (15 days). The last is 9 min 45 s after
  `START`. `NEXT` in the test follows from `START`.
- `END` in the test: the start of the last segment, which is its name, and its size.
- The LSNs in the test, if a record's layout changed, and `VERSION`, if the definition of a check did. Expect the same
  four facts: `a`, `b` and `c` fire at `START`, and `a` ends 15 s later.
- Where the log rolls, if a record's size changed: after the first request with which the facts of a segment come to 1,024
  bytes, without its header and snapshot. The number of `.seg` files the script waits for follows from it: the open
  segment, and the closed one before it, which is never compacted.
- The revision, the date and the format versions above.
