"""gateway: the process that takes HTTP from the senders of samples and reports to `ingest`
through its port (docs/adr/0080).

Ports and adapters: the domain turns the samples of a request into frames (`domain/`),
the application settles them on its one stream to `ingest` (`application/`), and the
adapter speaks HTTP (`adapters/http/`). The socket to `ingest` is the client in facts, which
`deliver` has too.
`compose.py` puts them together. It is the only way in for HTTP: `ingest` has none.
"""
