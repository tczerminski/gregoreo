# 73. The senders are a scraping cluster, not an HA pair

- Status: Accepted
- Date: 2026-12-23
- Amends: [0034](0034-ha-pairs-a-leader-per-cluster.md) (its words; the
  decision stands), [0066](0066-names-in-the-code-are-the-glossarys-terms.md)
  (which left the HA family unrenamed)

## Context

ADR 0034 keeps one stream from several scrapers that send the same targets.
It called them an "HA pair", and the word was everywhere: `HALeaderChanged`
in the code, `"ha"` in `tenant.json`, `ha_leader_changed` in the answers,
"HA leader a → b" on the pages.

"HA" on a database reads as the database's own high availability. gregoreo
has none yet, and replication (Raft) is planned to bring it, with nodes and a
leader of its own. Two things would then share the words "HA" and "leader".
An operator reading "HA leader changed" during an incident could not tell
whether gregoreo failed over or a Prometheus did, and the two call for
different actions. ADR 0048 asks for the opposite: one word, one meaning.

"Pair" was wrong too. The election takes any number of replicas: a third
Prometheus with the same cluster label works like the second.

## Options

1. **Keep "HA" for the scrapers and name gregoreo's own replication
   otherwise.** No change today. Refused: "high availability" is what people
   will look for when they ask about gregoreo's own nodes, so the clear word
   would sit on the wrong thing, and the explanation would be owed forever.
2. **`Scraper*` for the whole family** (scraper cluster, scraper leader).
   One prefix. Refused: a "scraper leader" reads as a scraper that leads the
   others. The scrapers know nothing of a leader; gregoreo elects one for the
   scraping of some targets.
3. **"Scraping pair".** Refused: a cluster may hold more than two.
4. **Scraping cluster, scraper replica, scraping leader, scrapers' config
   (chosen).** The group and the role are named for the work, the member and
   the setting for the scrapers themselves.

And for the former key `ha` in `tenant.json`:

- **An alias**, accepted beside `scrapers`. Refused: nothing is deployed, so
  it would serve nobody, and two spellings of one setting need a rule for
  when both are there.
- **A message of its own** ("renamed to `scrapers`"). Refused for the same
  reason: code for a reader who does not exist.
- **Refused as any unknown key (chosen)**: `unknown key 'ha'`. The loader
  refuses every unknown key already (`gregoreo/ingest/application/config.py`,
  "Why strict"), so an old file fails loudly and is never read as "no
  scrapers' config".

## Decision

| Term | Means | Was |
|---|---|---|
| **scraping cluster** | two or more scrapers sending the same targets | HA pair, HA cluster |
| **scraper replica** ("replica" where the context is clear) | one member of a scraping cluster | replica (HA) |
| **scraping leader** | the one replica whose samples are kept now | HA leader |
| **scrapers' config** | which labels name the cluster and the replica, and the failover timeout | HA config, HA policy |

"HA" alone is left for gregoreo's own replication, which does not exist yet.

| Where | Was | Is |
|---|---|---|
| `tenant.json` | `ha` | `scrapers` |
| fact kinds in answers | `ha_leader_changed`, `ha_config_applied` | `scraping_leader_changed`, `scrapers_config_applied` |
| events | `HALeaderChanged`, `HAConfigApplied` | `ScrapingLeaderChanged`, `ScrapersConfigApplied` |
| `bench stack` | `--ha`, `-ha` in a config's name, `ha` in `meta.json` | `--scraping-cluster`, `-scraping-cluster`, `scraping_cluster` |

Unchanged, on purpose:

- **The labels `gregoreo_cluster` and `__replica__`**, and the keys
  `cluster_label`, `replica_label` and `failover_timeout`. They never said
  "HA", and the labels are what senders are configured with; `__replica__` is
  also the name Mimir's HA tracker uses (ADR 0034, ADR 0035).
- **Every stored byte.** The WAL, the snapshot and the audit hold kinds as
  numbers, so no code, byte or format version changes, and a log written
  before reads as before.
- **Other products' names**: Mimir's "HA tracker" keeps its own.
- **Older ADRs and committed benchmark results.** They are records. ADR 0034
  has a table from its words to these; its file name stays, so links hold.

## Consequences

- When replication comes, "HA", "node" and an unqualified "leader" of the
  shard are free for it.
- A `tenant.json` with `ha` is refused at start, naming the key and the file.
- A reader of the answers that matches on the two former kinds finds nothing.
  The answers carry no version number that could say so; the kinds changed in
  place, which is acceptable only while nothing is deployed.
- `bench stack-report` still renders a run recorded before: a `meta.json`
  without `scraping_cluster` is reported as fed by one sender. That is true of
  the committed results, all recorded with `ha` false. A local run recorded
  with `--ha` would lose its note on the two replicas.

What would change this: nothing in the scrapers' part. If replication is
decided with other words than "node" and "leader", its ADR names them.
