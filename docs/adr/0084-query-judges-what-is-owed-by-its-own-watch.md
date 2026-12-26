# 84. `query` judges what is owed by its own watch

- Status: Accepted
- Date: 2026-12-25
- Builds on: [0038](0038-problems-are-facts.md) (what is overdue, and why 60 seconds),
  [0045](0045-query-process-and-explain.md) (`query`, its status page and its stream; the three
  cases of what is owed), [0082](0082-delivered-names-its-notifications.md) (what is owed is one
  machine)

## Context

A `deliver` that is not running reports no failure. No fact says that nobody delivers, so no
problem opens. The gateway's `/status` is 503 once the oldest notification owed has been the same
one for 60 seconds, but `query`'s status page had nothing to say it by.

`query` folds the audit, so it knows what is owed and which notification is the oldest. Two things
were missing: a judge of how long that has been so, and a way to tell a page that is already open.
A wait turns overdue because time passes. Nothing is written at that moment, and the live stream
sent only what an entry or the reader state changed.

## Decision

Decided: `query` keeps a watch of its own (`BoardWatch`), under the rule the gateway uses
(`OwedWatch`). Its poller tells it what is owed at each tick that read the audit soundly to its end.
When the oldest turns overdue, the stream sends an event of its own, `overdue`.

### Who judges

- **`query` asks the gateway.** One judge, so no two answers. Rejected: `query` reads only the log
  and the audit, and processes do not talk to each other (ADR 0032). The page would also lose its
  answer with the gateway.
- **`ingest` writes a fact after a while.** Its wall clock would then decide a fact, and a
  replay could not decide it again.
- **The page's script counts.** The limit would be in a second place and a second language, and
  the JSON stream would not have it.
- **A watch in each process, one rule among the facts (this).** Cost: two waits, which can start at
  different moments (Consequences).

### When the watch is told

- **At every tick.** During a catch-up the oldest is one of long ago, delivered further on in the
  audit. And a reader that met damage, or an error it retries, gives no entries, tick after tick. The
  watch would be told the same summary each time and call the delivery overdue after 60 seconds, while
  `deliver` may be delivering all along.
- **At a tick that is caught up, with no problem and no doubt of the audit (this).** All three are
  asked, since a read stopped by damage or by an error counts as caught up too. A series log that
  cannot be read does not matter: what is owed is the audit's to say.

While the watch is told nothing the wait is neither judged nor forgotten. If the audit cannot be read
for 100 seconds, and the first sound read shows the same oldest, it is overdue at once, and "since"
is still when the wait began: it did wait.

### Whether the overdue word still holds

The watch answers with the overdue word: the LSN of the oldest it judged, and since when. The view can
go on without the watch: in a burst longer than one tick reads, in a read that breaks off after
whole writes, in a fold that raises. The oldest judged may be delivered by then, and the next one has
waited for no time.

- **Clear the word at each such tick.** The wait would start again though the oldest never changed.
- **Compare it with the view when it is asked for (this).** `still_overdue` drops a word that is not
  about the view's own oldest. Cost: whoever shows the word has to ask it.

So within one `query` the word ends only when the view's oldest changes. The status page stops saying
"overdue" then, and also when a delivery problem opens, whose banner comes first (ADR 0045). Both take
an entry, and its delta (or a reset) carries the change: there is no event for the end.

A restart of `query` is the one end without an entry. The next `query` starts the wait again, so it has
no word for a minute. A browser that reconnects once the audit is folded lacks no entry and is sent
nothing about it: its page goes on saying "delivery overdue", while a page loaded then says
that the notification waits. The options:

- **The board's sections at every connect, when nothing is overdue.** Every page load would pay for one
  more event, and it would put a weaker word in the place of a true one.
- **The page names its state in the stream's URL,** and only one that says "overdue" is sent them. A
  mechanism, on the page and on the server, for one minute after a restart.
- **Nothing (this).** What the page says is true: the notification is still owed, and since then. It is
  the new watch that does not know yet. Cost: two tabs can differ for up to a minute,
  or longer while the new `query` cannot read the audit soundly to its end. The next entry that can move the board ends that, a delivery above all, and so does the next crossing. An entry
  that changes the timeline only does not.

### How an open page hears of it

- **A timer in the page.** See "Who judges".
- **A delta with no entries.** A delta is named by the last entry it carries, and a client at that
  position lacks nothing. One that is sent all the same would need an exception in the rule that
  a reconnect resumes by.
- **The status page rendered at every tick, and sent if it differs.** Five renders a second for each
  shard, for something that happens once in an outage.
- **An event of its own (this).** `overdue` is named by the client's position and moves nothing, as
  `reader` does.

The data of the event is rendered by an option, as that of the others is. By default it is one
JSON line:

```json
{
  "count": 2,
  "oldest_lsn": 2,
  "since": "2025-12-06T05:46:40Z"
}
```

The watch counts how often a wait turned overdue (its crossings), and each follower keeps the count
it has seen:

- **One event for each crossing.** A wait that goes on wakes nobody. A client that connects, or whose
  browser reconnects, while the wait is overdue is told once: it says only where it was, not what its
  page shows.
- **Never ahead of the client.** The event shows the view as it is. A client behind the view gets
  its delta first, or its page would say what its timeline does not have yet. So the position, the
  word and the rendering are taken in one hold of the lock.
- **A crossing that is over counts as seen.** If the oldest was delivered before the follower looked,
  there is nothing to send. Left unseen, it would wake the follower again and again.

It adds no thread, no lock and no timer: the poller ticks every 200 ms anyway, and the followers wait
on the condition they had.

## Consequences

- The status page says that a delivery is overdue from the first sound tick at or after the limit, 200 ms
  apart as a rule. A page that is open hears of it 250 ms later, the coalescing window.
- **The status page and `/status` can differ.** `/status` is judged afresh at each request: it asks
  `ingest`, whose acknowledgement tells the gateway's watch. But each wait starts when its own process
  first sees the oldest, and they differ by as much as those moments do: after a restart of
  either process, or for a notification decided without a frame of this gateway. "Since" on the
  page is the moment `query` first saw it, not when it was decided.
- A restart of `query` starts the wait again, from the end of its catch-up. A file for it would be state
  to keep for one minute's gain. A page that was open says "overdue" all through it ("Whether the
  overdue word still holds").
- An audit that cannot be read turns nothing overdue. A word judged before stays, as the page
  stays as of the last entry that could be read. The reader state says why.
- A poller that stopped on a bug judges nothing more. The reader state says that too.
- Overdue is not a problem, as no fact opened it, and `/api/shard` lists none. The status page's header
  counts it all the same (ADR 0045).
- What would change this: a fact that says that nobody delivers, such as a heartbeat of `deliver` in
  the log. Then the watch and the event would go, and the fact would come as a delta.
