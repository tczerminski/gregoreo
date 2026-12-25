# 15. HTTP ingestion: Prometheus' text format, one request per batch

- Status: Accepted; refined by [0033](0033-remote-write-ingestion.md); amended 2026-12-25 by
  [0080](0080-the-gateway.md): the endpoint is the gateway's
- Date: 2026-12-09

## Context

gregoreo could only be written to from Python, by calling `append` or
`append_batch`. To compare it with VictoriaMetrics + vmalert as a whole
stack (ADR 0014), both stacks must receive the same samples the same way:
over HTTP, with parsing paid on both sides. A database that replaces a TSDB
needs an ingestion endpoint anyway.

## Options

- **Prometheus remote write** (protobuf + snappy). This is what Prometheus
  and vmagent send, but it needs two libraries, and gregoreo has no runtime
  dependencies.
- **JSON of our own design.** Easy to parse, but no existing client speaks
  it.
- **Prometheus text format** at `/api/v1/import/prometheus`, the path where
  VictoriaMetrics accepts the same format.
  - What every exporter already produces.
  - Can be written by hand with curl.
  - No dependencies.
  - Lets a client switch between the two databases without changes.

How a request maps to the store:

- One request is one `append_batch`: group commit (ADR 0013) at the
  granularity clients already batch at.
- Answer when? Before the checks run (like VictoriaMetrics, which answers
  once samples are buffered) or after the samples are durable and checked.

## Decision

- `gregoreo.infrastructure.http_ingest` uses the Prometheus text format on
  the standard library's `HTTPServer`. It handles one request at a time,
  because the store is single-writer.
- A request is answered after its batch is durable and the checks have run:
  - 204 when every sample was written;
  - 400 listing the unparsable lines and rejected samples. The valid ones
    are still written.
- A sample without a timestamp gets the request time in milliseconds.
- Parsed label sets are cached by their text.

## Consequences

- curl, the benchmark, or anything that can send the text format can
  ingest, with zero dependencies.
- A client cannot pipeline requests: one slow sync delays the next request.
  Acceptable at one request per scrape; revisit with remote write.
- Not covered yet: auth, gzip, OpenMetrics extras, remote write.
- Python parses every line: on the same input, that is gregoreo's cost
  against VictoriaMetrics' Go parser, and the benchmark shows it.

## Amended 2026-12-25: the endpoint is the gateway's

`ingest` has no HTTP any more. The gateway (ADR [0080](0080-the-gateway.md)) takes the text
format at the same path, one request at a time, and a sample without a timestamp still gets
the time of the request. What differs: a request can be answered 503, the format is read as
Prometheus reads it but for the differences ADR 0080 lists, and there is no cache of parsed
label sets.
