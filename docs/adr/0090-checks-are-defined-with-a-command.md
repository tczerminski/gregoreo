# 90. Checks are defined with a command, a client of the ingest port

- Status: Accepted
- Date: 2026-12-28
- Amends: [0032](0032-serve-and-query-are-separate-processes.md) (a person reports facts too),
  [0044](0044-the-check-language-and-the-config-compiler.md) (Decision 6: where a definition is refused; Decision 7:
  what the port takes),
  [0065](0065-one-directory-per-process.md) (a second tool beside `verify/`),
  [0081](0081-compose-runs-a-container-per-process.md) (a service that no `up` starts),
  [0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)
  (the command exists)
- Builds on: [0088](0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md) (what a client
  does after a refused bundle, or none), [0032](0032-serve-and-query-are-separate-processes.md) (`ingest` is the only writer),
  [0085](0085-a-checks-definition-is-a-fact.md) (definitions are read from the audit)

## Context

Checks come only through the ingest port (ADR 0089), and nothing of gregoreo reported one. A person
needs a way to define, change, remove and see them. The port's page says what a client has to do so
that it undoes nobody's change. What is open: where the command lives, what it may know, how long it
tries, and what it says when it does not know.

## Decided

**1. A tool in a package of its own, `gregoreo/define/`, that imports only `facts`.** The options:

- *in `ingest/`*, beside the rules it is judged by. Then it could lean on what `ingest` knows, and
  nobody would notice that the page of the port does not say enough;
- *in `__main__.py`*, which wires commands and is near its limit of size;
- *a package of its own* (chosen). It is the first client that reports bundles, so it shows whether the
  page is enough to write one. It is no process: it ends. `tests/test_architecture.py` holds both rules.

**2. One command is one bundle, all or nothing.** What does not fit is refused, with how many would. It
is never divided: half of a change of twenty checks is a state nobody asked for. Cost: a person divides a
very large change by hand.

**3. What is in force is read from the audit, `list` by the audit alone.** The port has no question for
it, and needs none. So `list` works while `ingest` is down. Cost: each run reads the whole audit.

**4. The identical bundle is repeated for 10 s, and that is the time for `ingest`, whatever the command does
with it:** reaching it, its answers, the tries after a refusal. It begins after the first reading of the
audit. That takes a second for 100,000 alert changes, and counted in, a long audit would leave no time for an
`ingest` that is well. A log that is not there yet is waited for before that, for 10 s of its own, so 20 s
at most are spent waiting. The options
were a time for each try, as the port's other clients have, and a number of tries. With either nobody could
say when the command gives up. Between two tries it waits 0.1 s, always the same. The port's page
had every client wait longer each time. That is for one that never gives up; this one is gone after a
hundred connects at most, and a wait that grows would only make it miss the `ingest` that has just started.

**5. "Not known" is said, and is not "failed".** If a bundle went out and no answer came, the exit is 75
and the line says to look with `list` first. A new run is no repeat: it reads the audit anew, so it could
bring back a check that somebody removed since. The option was for the command to look by itself. But
`ingest` may still write the bundle after the look, so the answer would be a guess. It is said however the
command ends once a try went unanswered: at a refusal, at an `ingest` that cannot read the bundle, at an
audit that fails. After Ctrl-C (130) it is said as soon as a bundle went out, also if an answer came:
one rule, which is never wrong. The line comes once the command runs. While Python still loads it, for
some 0.3 s, Ctrl-C ends it with Python's own traceback, and nothing was sent.

**6. After a refusal because something changed (15, 19), it reads again.** If one of its own checks was
changed, it stops with 65 and says what is in force: a person decides which holds. If not, it reports
again, three bundles in all, as the page has it. The option was to stop at each refusal. Then a removal of
one check would fail another person's definition of a different one.

**7. The command is stricter than the port in two places.**

- *A removal of a name with nothing in force* is refused before anything is sent. The port accepts it, as a
  repeat needs. For a person it is a typo, and "removed" would hide that the check meant runs on.
- *A key given twice in a check's file* is refused. Python's `json` keeps the last one, so an alert
  would go by a threshold that nobody meant.

**8. A check that is quarantined at once is exit 0**, with its problem on stderr. The definition is a fact
and in force, and 65 would say that it is not. `ingest` tells its open problems before it answers, so the
command knows without asking.

**9. A name is printed so that it stays on its line.** A name is any text. Printed as it is, one with a
line break could forge a line of the command. What is not printable is shown as its escape. The option, to quote
every name, is as safe, and then no name could be copied into the next command.

**10. `--data` and `--socket` may stand before the verb.** So the compose service `define` gives both,
and a person types the verb and the rest. The service has a profile, `tools`, so no `up` starts it.

**11. The files of checks have a directory of their own, `checks/` beside `config/`.** In `config` they
would lie beside `shard.json`, which `define config/*.json` would take for a check, and `ingest` refuses a
config with `checks` in it (ADR 0089).

**12. A line says what the fact at its LSN did.** Two people may come to one definition by different ways.
Then the answer is the LSN of the first, and what that one replaced is not what this command had read.
"In place of" is taken from the audit read after the answer. The option was the reading before the
report, which is wrong just then. Without that audit the line has the LSN and no "in place of". The audit
is followed and not read anew, so this costs only what was written since.

**13. The exit code is about the checks, and an output that fails does not change it.** A script that reads 1
for a check that is defined would define it again. The option, a code of its own for a lost output, would hide
which of the two happened. The failure is told on stderr, if that works. A socket or an audit
that this user may not use is 2, at once: waiting would not make it theirs. When that is met after a bundle
went out, at a later reading of the audit or at another connect, 2 comes with the bundle's fate, as 70 does.

## Consequences

- The quick start needs no script that opens the log.
- `ingest` still judges every definition: the command's refusals are a help to a person, not a guard.
- There is no "make the shard run just these files". It would have to tell a deleted file from a check that
  came from elsewhere.
- What would change decision 4: definitions that take `ingest` longer than some seconds
  ([checks-cost.md](../bench/checks-cost.md#a-bundle-that-defines-checks)).
- The exit codes are in the [package's README](../../gregoreo/define/README.md#exit-codes).
