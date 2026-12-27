# Exchanges of bundles

Whole streams with a BUNDLE, in the form of the files in [`exchanges/`](../README.md#exchanges).
They have a directory of their own, as they start from another state: a log with nothing in
it, so no check is defined, nothing is owed and no problem is open.

`given` holds, where the file needs them:

- `log_id`: the id of the log, LOG_ID of a client that read its audit;
- `defined`, `removed`, `defined_again`: the LSNs of the facts the exchange writes, in this
  order. A client takes the first two from the audit and `ingest` answers with them.

An `ingest` that takes a BUNDLE plays them as tests/test_port_exchanges.py plays the others,
all of them. Until `Stream.take` takes one, tests/test_port_bundle_frames.py holds their bytes
to the page and nothing plays them.
