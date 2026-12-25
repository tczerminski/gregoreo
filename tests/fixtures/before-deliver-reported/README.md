# A shard written by the release before

`data/` and `config/` were written on 2026-12-25 by the processes of e6f3cb92 (`master`), whose `ingest` told
the alerts itself and had nobody to tell them to. So four notifications are owed and the delivery problem is open.
Each format is there: the WAL with its snapshots (version 7), two `.col` files (1), the catalog and the audit (2).

`tests/test_directory_of_the_release_before.py` serves a copy of it. When a format's version is raised, that test fails
on purpose, as no reader of an older one is kept (ADR 0042). Then replace `data/` by one that the first revision with the
new version writes.

## How it was made

40 requests to the gateway, `POST /api/v1/import/prometheus`, 15 s of sample time apart. Each has one sample of each
host, in the order `a`, `b`, `c`: the LSNs in the test follow from it. The body of the first, and of each later one
(with its own time):

```text
temp{host="a"} 0.95 1798200000000
temp{host="b"} 0.95 1798200000000
temp{host="c"} 0.95 1798200000000
```

```text
temp{host="a"} 0.5 1798200015000
temp{host="b"} 0.95 1798200015000
temp{host="c"} 0.95 1798200015000
```

The steps, in Python, at the root of a checkout of that revision, in its `dev` container, with `config/` copied to
`/tmp/shard/config`. They leave `/tmp/shard/data`:

```python
import signal, subprocess, sys, time, urllib.request
from pathlib import Path

START = 1798200000000  # 2026-12-25T12:00:00Z
shard, gregoreo = Path("/tmp/shard"), [sys.executable, "-m", "gregoreo"]
(shard / "data").mkdir()

where = ["--config", shard / "config", "--data", shard / "data"]
ingest = subprocess.Popen([*gregoreo, "ingest", *where, "--socket", "/tmp/port"])
while not Path("/tmp/port").exists():
    time.sleep(0.05)
gateway = subprocess.Popen([*gregoreo, "gateway", "--socket", "/tmp/port", "--port", "18001"])
time.sleep(1)

for n in range(40):
    values = {"a": 0.95 if n == 0 else 0.5, "b": 0.95, "c": 0.95}
    lines = [f'temp{{host="{host}"}} {value} {START + n * 15000}' for host, value in values.items()]
    url = "http://127.0.0.1:18001/api/v1/import/prometheus"
    urllib.request.urlopen(urllib.request.Request(url, data="\n".join(lines).encode()))
time.sleep(1)  # for the compactions

for process in (gateway, ingest):  # in this order
    process.send_signal(signal.SIGTERM)
    assert process.wait(20) == 0
```

## What changes with a new one

- `START`, here and in the test. The samples must lie near the wall clock of the day it is made: `ingest` refuses one
  more than 10 minutes ahead of it (`future_margin`) or older than the retention (15 days). The last is 9 min 45 s after
  `START`. `NEXT` in the test follows from `START`.
- `END` in the test: the start of the last segment, which is its name, and its size.
- The LSNs in the test, if a record's layout changed, and `VERSION`, if the definition of a check did. Expect the same
  four facts: `a`, `b` and `c` fire at `START`, and `a` ends 15 s later.
- The revision, the date and the format versions above.
