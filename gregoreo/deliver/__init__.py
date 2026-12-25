"""deliver: the process that follows the audit, hands each notification owed to a
sink, today the journal, and reports it to `ingest` (docs/adr/0065, docs/adr/0083).

Ports and adapters: the domain says where in the audit a notification is
and which go out together (`domain/`; what is owed is said by the facts' `Owed`), the
application is the `Deliverer` use case and the three ports it owns
(`application/`), and the adapters implement them (`adapters/`). Only the
composition root, `gregoreo/deliver/compose.py`, imports the adapters.
"""
