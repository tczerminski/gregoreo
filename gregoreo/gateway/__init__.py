"""gateway: the process that will take HTTP from the senders of samples and report to
`ingest` through its port (docs/adr/0080). Today its core only, with no HTTP.

Ports and adapters: the domain turns the samples of a request into frames (`domain/`),
the application settles them on its one stream to `ingest` (`application/`), and the
adapter holds the socket (`adapters/port/`).
"""
