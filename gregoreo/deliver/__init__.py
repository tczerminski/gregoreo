"""deliver: the process that follows the audit and hands each notification to a
sink, today the journal (docs/adr/0065).

Ports and adapters: the domain says what is owed (`domain/`), the
application is the `Deliverer` use case and the two ports it owns
(`application/`), and the adapters implement them (`adapters/`). Only the
composition root, `gregoreo/deliver/compose.py`, imports the adapters.
"""
