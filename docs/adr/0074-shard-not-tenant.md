# 74. One word, shard: "tenant" goes

- Status: Accepted
- Date: 2026-12-23
- Amends: [0026](0026-config-from-the-repo-identity-and-config-applied.md) and
  [0029](0029-retention-ttl-per-tenant.md) (the word and the settings file's
  name; the decisions stand)

## Context

The documents and the code had two words for one thing. A *tenant* was one
log, one config and one TTL; a *shard* was one WAL and its one writer. The
glossary said they were one to one, and kept both "because a tenant is the
unit of config and retention, and a shard the unit of the log".

One log has one writer, one config, one TTL and one clock, so the two units
never differ. A reader still had to ask whether they did: is "one TTL per
tenant" one per shard? Can a check that never crosses a tenant cross a
shard? ADR 0048 asks for one name per domain term, with no synonyms.

"Tenant" also promises something that does not exist. In Mimir, and in other
systems with an `X-Scope-OrgID` header, a tenant is a customer isolated from
the others inside one installation. gregoreo has no customers: it has data
directories, each with its process.

## Options

1. **Keep both words**: a tenant is the unit of config, a shard the unit of
   the log. Refused: a distinction with no case where the two differ is a
   synonym, and every rule has to be read twice. A tenant spread over several
   shards, as ADR 0020's "one data directory per tenant per shard" suggests,
   is not such a case: each shard applies its own config as facts in its own
   WAL, and what spans shards is the cluster, which has its own name.
2. **Keep "tenant" and drop "shard".** Refused: sharding (ADR 0020) needs the
   word for its leaf and aggregating shards, the explorer's pages already use
   it, and "tenant" says customer to anyone who knows Mimir.
3. **"Shard" alone (chosen).**

And for the settings file, `tenant.json`, now `shard.json`:

- **An alias**: read `tenant.json` when `shard.json` is missing. Refused:
  nothing is deployed, so it would serve nobody, and two names of one file
  need a rule for when both are there.
- **Ignore the former file**, as any other file in the directory is ignored.
  Refused: every key is optional, so the start would succeed on the defaults.
  A shard that keeps 90 days would run on the default TTL of 15, and its next
  roll would delete the older data. Not the start itself, so nothing would
  look wrong until the data is gone.
- **Refuse it by name (chosen).** Unlike a renamed key (ADR 0073), which the
  loader refuses as unknown with no code of its own, a file nobody reads is
  refused only if something looks for its name.

## Decision

Decided: **shard** is the only word. A shard is one WAL and its one writer,
with one config, one TTL and one clock: a data directory and the config that
goes with it. Two TTLs mean two shards. A check's name is unique within its
shard, no expression crosses a shard, and no operator state is shared between
shards.

| Was | Is |
|---|---|
| tenant | shard |
| tenant time (planned) | shard time: time is told by facts, and facts are ordered per WAL |
| `tenant.json` | `shard.json`: the same keys, defaults and errors |
| `open_tenant_store` | `open_store` |

`load_config` refuses a config directory that holds `tenant.json`, whatever
the file holds, whether or not `shard.json` is there too, and before any other
file is read:

```text
<dir>/tenant.json: was renamed, use 'shard.json'
```

Only a name that is not there counts as absent, for `tenant.json` and
`shard.json` alike. A symlink of the former name is refused as the former name
even when its target is gone; a `shard.json` whose target is gone, and a config
directory without search permission, are refused with the system's error.
Taking any of them for "no settings" would start on the defaults, with the same
loss at the next roll as ignoring the former file. What an operator meets is in
the [gotcha](../../gregoreo/ingest/docs/gotchas.md#a-leftover-tenantjson-or-a-config-that-cant-be-read-stops-every-command).

Every command that takes `--config` loads it this way. `ingest` exits 2, as for
any bad config, before it touches the data directory.

Unchanged, on purpose:

- **`TenantLog` and `tenant_log.py`.** The class is due to be split into a
  reader and a writer, which brings new names; renaming it first would change
  every place that uses it twice. (Done the same day: `LogReader` and
  `LogWriter`, ADR [0075](0075-a-log-reader-and-a-log-writer.md).)
- **Older ADRs and committed benchmark results.** They are records. Read
  "shard" where they say "tenant", and `shard.json` where they say
  `tenant.json` (ADRs 0034, 0035 and 0073 too); ADR 0020's "one data directory
  per tenant per shard" is one per shard. ADR 0029's file name stays, so links
  hold.
- **Other products' words**: Mimir's tenants keep their name.
- **Every stored byte.** No format holds the word.

## Consequences

- A config directory from before this change is refused at start until its file
  is renamed. The rename is the whole migration.
- **`open_store` had another meaning before.** It was also the name of the
  root of the single-file mode, which ADR 0039 removed. ADRs 0024, 0029 and
  0039 mean that one when they say `open_store`, and today's function when
  they say `open_tenant_store`.
- "Tenant" is free. Not decided: several customers behind one endpoint, each
  owning one or more shards, chosen at ingestion by an HTTP path or a header
  such as `X-Scope-OrgID`. The word may return then, for the customer who owns
  shards and never for a shard.

What would change this: a unit of config or retention that spans several logs.
It would need a name of its own.
