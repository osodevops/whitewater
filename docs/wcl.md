# Whitewater Control Language v0



Whitewater Control Language (WCL) is a SQL-inspired declarative language for logical control-plane resources. WCL is submitted through the authenticated Admin API, parses into a typed command model, and executes through the same `ControlController` used by typed HTTP commands, `wwctl`, SDKs, and future MCP interfaces.



See the [Whitewater Admin API](admin-api.md) for authentication, typed JSON commands, and client examples.



## Prototype status



WCL v0 uses the persistent three-Node Control Plane in the standard development Riverbed. Requests may reach any Node, are forwarded to the elected leader, and complete after majority commit.



Current limitations:



- Multi-statement scripts commit one successful statement at a time through the Control Plane; they are not atomic control transactions yet.

- Namespace grants can be created and explained but are not enforced until API-key principals are implemented.

- `DROP FEED` tombstones catalog metadata and does not purge stored history.

- Writer and Reader definitions are logical resources; prototype Writer and Reader sessions exist over the authenticated API.

- Named Reader Cursors are replicated Control Plane metadata; Subscription definitions are metadata-only (`stage=declared`), with shared progress and member leases still unimplemented.

- WCL-created Feeds use immutable FeedId-based physical storage names, so rename does not move files.



Every response includes:



```json

{

  "authority": "control_plane",

  "warning": ""

}

```



## Execute WCL over HTTP



```bash

curl -X POST http://localhost:7071/v1/admin/wcl \

  -H 'authorization: Bearer whitewater-local-development-admin-key' \

  -H 'content-type: application/json' \

  -d '{

    "script": "CREATE DOMAIN orders; SHOW DOMAINS;"

  }'

```



## Execute with wwctl



```bash

export WHITEWATER_API_KEY='whitewater-local-development-admin-key'



wwctl

```



```text

whitewater> SHOW DOMAINS;

whitewater> CREATE DOMAIN orders;

whitewater> \\help

```



One-shot and file execution:



```bash

wwctl --execute "SHOW DOMAINS;"

wwctl --file setup.wcl



wwctl --endpoint http://localhost:7072 \

  --execute "DESCRIBE FEED orders.created;"

```



`WHITEWATER_ENDPOINT` changes the default endpoint. The host default is `http://127.0.0.1:7071`.



The Docker image also contains `wwctl`:



```bash

docker exec <node-container> \

  wwctl --endpoint http://127.0.0.1:7070 \

  --api-key 'whitewater-local-development-admin-key' \

  --execute "SHOW FEEDS;"

```



## Names



Domains, Feeds, Writers, Readers, and Roles use lowercase dotted names:



```regex

^[a-z][a-z0-9]*(\.[a-z][a-z0-9]*)*$

```



Maximum encoded length is 512 bytes.



A Feed must belong to an existing Domain. The longest matching Domain prefix owns the Feed.



```sql

CREATE DOMAIN commerce;

CREATE DOMAIN commerce.orders;

CREATE FEED commerce.orders.created;

```



`commerce.orders.created` belongs to `commerce.orders`.



## Create resources



### Domain



```sql

CREATE DOMAIN orders;

```



`CREATE SPACE`, `SHOW SPACES`, `DESCRIBE SPACE`, `RENAME SPACE`, and `DROP SPACE` remain compatibility aliases for the same Domain. They do not create a second namespace or change existing Feed IDs, request IDs, or stored Cursors. New scripts should use `DOMAIN`/`DOMAINS`.



### Feed



```sql

CREATE FEED orders.created;

```



A Feed receives an immutable FeedId and FeedId-based storage location.



### Writer



```sql

CREATE WRITER checkout

  TO orders.created;

```



Writer identity remains attached to FeedId across Feed rename.



### Reader



```sql

CREATE READER audit

  FROM orders.created

  START AT BEGINNING;

```



Start at current time:



```sql

CREATE READER analytics

  FROM orders.created

  START AT NOW;

```



Start from an opaque Cursor:



```sql

CREATE READER recovery

  FROM orders.created

  START AT CURSOR 'AbGTj_j2...';

```



Every Reader has independent durable prototype progress.



### Subscription declaration



```sql

CREATE SUBSCRIPTION orders.billing

  FROM orders.created

  START AT BEGINNING;

```



The start position is `BEGINNING`, `NOW`, `TIMESTAMP <ns>` on the ingest clock, or `CURSOR '<value>'`. A timestamp or explicit Cursor start resolves internally to per-Range positions when the first member joins — a timestamp start delivers the first record accepted at-or-after the threshold, and a Cursor start resumes after the last record at-or-before it in merged order, the same skip a Reader `after` read applies. Unknown or foreign-Feed Cursors fail closed:

```sql
CREATE SUBSCRIPTION orders.timeshifted
  FROM orders.created
  START AT TIMESTAMP 1735689600000000000;

CREATE SUBSCRIPTION orders.replaying
  FROM orders.created
  START AT CURSOR 'AbGTj_j2...';
```

A Subscription is owned by the Domain of its name; its source Feed may live in another Domain — cross-Domain consumption reads immutable history while progress stays owned locally. The source can instead be the whole Domain — the Subscription's *own* Domain only — covering every current and future Feed under immutable Domain identity, with per-Feed progress tracked incrementally (no global cross-Feed order is promised):

```sql
CREATE SUBSCRIPTION orders.everything
  FROM DOMAIN orders
  START AT BEGINNING;
```

An optional `DELIVERY DELAY <n><ms|s|m|h|d>` tail holds delivery back until a record's ingest timestamp is at least the declared duration in the past — the standard delayed-delivery floor, with no client-side polling guesswork:

```sql
CREATE SUBSCRIPTION orders.delayed
  FROM orders.created
  START AT BEGINNING
  DELIVERY DELAY 30s;
```

A not-yet-eligible record stays parked: it never advances the frontier early and cannot be overtaken within its own key order, while already-eligible records continue to deliver. Member fetches and declared Pipes honor the same delay, the member fetch response reports `next_delivery_ns` when work is parked, and a zero duration is refused.

An optional `MAX DELIVERY ATTEMPTS <n> THEN QUARANTINE|SKIP` tail bounds redelivery of a stuck head. A claim's durable delivery-attempt count is its work-lease epoch — it only advances when abandoned work is genuinely reclaimed (expiry or member transfer), never on a clean acknowledge:

```sql
CREATE SUBSCRIPTION orders.payments
  FROM orders.created
  START AT BEGINNING
  MAX DELIVERY ATTEMPTS 5 THEN QUARANTINE;
```

When a claim arrives at an attempt beyond the budget, the fetch commits the declared disposition against the would-be page and serves the records behind it in the same response — `THEN QUARANTINE` moves the head positions into the releasable quarantine evidence set for later SEEK/reprocessing, while `THEN SKIP` records them in the bounded `skipped` set as a final disposition. The decision commits atomically with the frontier mutation and a once-only marker on the claim, so a retried fetch replays the recorded disposition rather than draining a second page, and a stale member or expired lease is fenced. The fetch response reports the committed `exhausted` evidence (`disposition` plus the per-range positions passed over), and the admin progress view exposes the durable `skipped` set alongside `quarantined`. A zero budget is refused.

Either way the Subscription remains `declared` until member delivery lands: it does not create an internal Feed, permit joining members, or establish shared Cursor progress yet — member Feeds attach in the same catalog commit that creates them (existing Feeds honor the declared start, newly discovered Feeds start at their first retained record), a Feed moved to another Domain drains its fenced membership rather than silently discarding pending work, and `DESCRIBE SUBSCRIPTION` reports per-Feed `member_feeds` states; member join itself stays refused honestly until shared delivery lands. Existing named Readers remain independent and are not silently converted into shared Subscriptions.



### Pipe declaration



```sql

CREATE PIPE orders.enrich

  FROM SUBSCRIPTION orders.billing

  TO FEED orders.enriched;

```



A Pipe declares a managed consume-process-append binding: the named Subscription's durable frontier drives the input, and every delivered record flows through the declared operation into the declared output. Two operations exist:

- `TO FEED` - `forward`: copy each record to the output Feed unchanged.
- `TO FEED ... ENRICH` - point-lookup enrichment (below).
- `TO STATESTORE` - `window`: accumulate each record into the rolling event-time windows of a managed StateStore view — every pane row aggregates an exact trailing `(pane_end - window_ns, pane_end]` interval — grouped by a projection:

```sql
CREATE PIPE orders.minute_totals
  FROM SUBSCRIPTION orders.billing
  TO STATESTORE orders.minute_totals
  WINDOW 5m BY JSON 'customer' SUM JSON 'amount';
```

- `TO FEED ... ENRICH STATESTORE <store> [STRICT] [NAMED '<key>'] BY <spec> [MISS DROP]` - `enrich`: resolve one StateStore row per record by the projected key and copy its payload into the output record's Metadata (`enrich.payload`, plus `enrich.matched` = `"true"`/`"false"` and `enrich.seq` = the serving replica's applied journal sequence as versioned evidence). `NAMED '<key>'` resolves through one of the store's declared secondary named keys (the same `by_named` postings contract public row reads use) instead of the primary key. Misses and unprojectable keys forward with `enrich.matched = false` by default; `MISS DROP` consumes a miss without emitting, and `MISS QUARANTINE <feed>` routes the miss to a declared quarantine Feed (any Domain, distinct from input and output) stamped `enrich.quarantine = true` — either way the frontier still commits inside the same effect, so a miss is an acknowledged, replay-identical decision rather than a lost record. An unreachable store makes the drive retry rather than journal a fake miss. The resolution is journaled inside the effect's `Declare`, so applied outputs never re-resolve and concurrent drives converge on whichever `Declare` committed first. Without `STRICT` (the default `Latest`) a reachable replica's applied state answers; `STRICT` requires the replica to have applied through its committed frontier — lagging replicas are skipped and a fully lagging store makes the drive retry rather than journal a stale row.

```sql
CREATE PIPE orders.customer_enrich
  FROM SUBSCRIPTION orders.billing
  TO FEED orders.enriched
  ENRICH STATESTORE orders.profiles STRICT NAMED 'email' BY JSON 'customer'
  MISS QUARANTINE orders.unenriched;
```

The window clause takes a duration (`<n>ms|s|m|h|d`), an optional clock policy (`EVENT` or `INGEST`, defaulting to `EVENT` - `event_time_ns` vs `ingest_time_ns`), an optional `MAX_LATE <dur>` lateness bound (event clock only - a record arriving more than that far behind its own `event_time_ns` quarantines into a countable per-group `late` row under sentinel pane `-1` rather than revising a closed pane or vanishing), an alternative `WATERMARK <dur> [GRACE <dur>]` lateness model (event clock only - the pipe commits a durable, monotone event-time horizon `max(event_time) - WATERMARK` into a reserved store row inside the same effect as the pane writes, so every replica and every driver replans closes identically; a pane closes once the horizon passes its end, a late event landing in an already-closed member window *revises* it while `horizon <= pane_end + GRACE` - the re-emit publishes an explicit `revision` count instead of silently deduping - while still contributing to its later member windows, and only an event whose every member window the horizon passed by more than GRACE quarantines into the same countable `late` row; `GRACE` absent means only a horizon exactly at the edge still revises; `WATERMARK` and `MAX_LATE` are mutually exclusive and `GRACE` requires `WATERMARK`), an optional `EXPIRE <dur>` retention bound (a pane row or emitted-revision marker deletes once `pane_end + EXPIRE` is behind the ingest/wall clock, emitted or not - it must exceed `MAX_LATE` or `GRACE` when declared alongside so a pane provably closes, and its revision memory provably outlives the revision bound, before it may expire), an optional `LIMIT KEYS <n>` active-Key bound (1-512; the fetch-time scan must enumerate the store's `key` posting exactly, and a truncated scan provably means more than `n` Keys, so it admits nothing - refused records accumulate one shared `__keycap__` sentinel row under pane `-1` keeping the rejected-input count enumerable without per-Key state growth; `0` is refused at declaration), an optional `LIMIT BYTES <n>` pane-state byte bound (1-262144, i.e. at most 256 KiB; accounted bytes per pane row are `4 + group_len + 8 + 26` - the row key plus its 26-byte v2 accumulator (the versioned encoding leaves headroom for future codecs; legacy 24-byte v1 rows still decode), enumerable through the `key` posting - so an in-budget store always fits inside the 8192-row scan; records merging into an existing (group, pane) row never grow the budget, while a record needing new member rows that would exceed the bound refuses whole — partial membership would silently under-aggregate windows — accumulating one shared `__bytecap__` sentinel row under pane `-1`; a saturated scan fails the drive closed for retry rather than guessing capacity; `0` is refused at declaration, and `LIMIT KEYS`/`LIMIT BYTES` compose in either order), `BY <spec>` for the grouping projection, an aggregation of `COUNT`, `SUM <spec>`, or `AVG <spec>`, and an optional `EMIT TO FEED <feed>` tail (requires `MAX_LATE` or `WATERMARK` - without a lateness bound no pane ever provably closes) that publishes one JSON result record per closed pane - `{group, pane, pane_start_ns, pane_end_ns, window_start_ns, window_end_ns, count, sum, average, store_seq, revision}` (pane fields are the row's identity and close coordinates; the window fields carry the aggregated `(pane_end - window_ns, pane_end]` interval) (`store_seq` is the StateStore journal's applied sequence the pane was read against — the versioned evidence for the result; `revision` is `1` for the first publish and `n+1` when a late event revises an already-emitted pane, derived from a durable `emitted` marker row that survives the pane-row delete so a retried re-emit can never silently dedupe onto the first publish) - to a declared Feed and deletes the pane row atomically with the emission); specs use the same `KEY`, `METADATA 'name'`, `JSON 'path'` vocabulary as Index fields. The target StateStore must declare non-unique named keys `key` and `pane`, which is what makes pane rows enumerable by group or pane index without knowing composite row keys. Window state advances exactly once per committed input inside the effect's atomic boundary; the committed watermark horizon, each emission's revision marker, and the pane close/expiry set all journal inside the same Declare, so a replayed drive restates the identical mutation rather than re-scanning live input.

A Pipe belongs to the Domain of its name, and its input Subscription must belong to that same Domain — the Subscription is the Pipe's own durable frontier. Every other endpoint may live in another Domain: forward/enrich output Feeds, the enrich lookup StateStore and quarantine Feed, the window pane StateStore, and the emission Feed can all cross Domain boundaries. `forward` Pipes may not write back to their own input Feed (identity-checked by FeedId, so the rule holds across Domains). The consumed Subscription and the output Feed cannot be dropped while the Pipe is active; drop the Pipe first.

Each Node runs a Pipe supervisor loop (`WHITEWATER_PIPE_DRIVE_INTERVAL_MS`, default 1000ms, minimum 100ms) that drives every active Pipe whose consumed Subscription's progress owner is that Node; ownership moves simply move the drive to the new owner. The internal `POST /internal/pipe/drive` route runs one bounded consume-declare-apply cycle on the progress owner for explicit drives and diagnostics.

A cycle fetches a page after the committed frontier, commits a `Declare` carrying the frontier evidence and per-record deterministic writer identities, appends outputs through the normal owner-routed append path, commits the consumed frontier, then marks the effect `Applied`. Drivers do not hold a member work lease; concurrent drives over the same frontier produce identical journal mutations, and a stale frontier loses the compare-and-set when committing progress. When no member has ever joined the consumed Subscription, the driver bootstraps the declared-start frontier itself under a deterministic request identity.

Two Pipes consuming the same Subscription share its frontier and split deliveries like cooperating members of one consumer group; declare one Subscription per Pipe for independent fan-out.



```sql

DROP PIPE orders.enrich;

Pause a Pipe without losing its declaration, then resume it:

```wcl
PAUSE PIPE orders.enrich;
RESUME PIPE orders.enrich;
```

`PAUSE` is cooperative between drives: an in-flight effect finishes, the
consumed frontier stays put, and every later drive skips the Pipe until
`RESUME`. Both are idempotent.

Move a Pipe's compute lease to another storage-eligible Node:

```wcl
MOVE PIPE COMPUTE orders.enrich TO NODE storage-3;
```

Every Pipe carries an epoch-fenced *compute lease* naming the single Node
authorized to drive it. `DEFINE PIPE` seeds the lease co-located with the
input Subscription's progress owner; `MOVE PIPE COMPUTE` migrates it
independently — the Subscription's progress placement is untouched.
The lease carries no replica state, so a move is a single catalog
compare-and-set that bumps `compute_epoch`: the previous owner starts no
new drives, and an in-flight drive finishing late converges on the same
deterministic Declare journal. `SHOW PIPES` reports `compute_owner` and
`compute_epoch`; `DRAIN STORAGE NODE` plans a lease move for every Pipe
whose lease sits on the draining Node, and a dropped Pipe's lease retires
with it.

```



### Distributary

A Distributary is the built-in cross-Riverbed copy mechanism: a managed
pull of one remote Feed into one local Feed, named for a branch that
carries water out of the main river to another. Declare the remote
route once, then bind remote Feeds to local targets:

```wcl
CREATE RIVERBED LINK upstream
  AT 'https://dr-1:9392,https://dr-2:9392'
  WITH KEY ENV WHITEWATER_DR_KEY;

CREATE DISTRIBUTARY mirror.orders FROM LINK upstream
  FEED orders.events INTO mirror.orders_copy;
```

A Riverbed Link names up to eight remote endpoints plus the environment
variable each Node reads for the remote credential — the replicated
catalog stores the variable name, never key material. A Distributary
preserves each record's Key, `event_time_ns`, and Metadata while
minting new local Cursors; the destination's history is its own, so a
promoted copy is a real Feed, not a tombstone reference.

Durable progress lives on the remote as a named Reader frontier derived
from the Distributary's id: the owner Node's driver opens a remote
Reader session, copies a bounded page, and acknowledges the delivered
cursor only after every append lands. A crash between append and ack
makes the remote redeliver; each record's append rides a request id
derived from `(distributary_id, source_cursor)`, so the destination
dedups the replay — copy semantics are effectively-once, never
at-most-once. Feed-derived StateStores on the destination simply
re-derive from the copied Feed.

A Distributary can also ship a *manual* StateStore — the store
whose only history is its replicated mutation journal, with no
Feed to re-derive from:

```wcl
CREATE DISTRIBUTARY mirror.profiles FROM LINK upstream
  STATE-STORE profiles.prod INTO mirror.profiles_copy;
```

The local target must be a manual StateStore the operator
declared first (Feed-derived targets refuse — they already
re-derive). The driver pages the source's committed journal via
`POST /v1/state-stores/journal-entries` (read scope on the remote
credential), then replays each mutation in sequence order through
`POST /v1/state-stores/replay` — `put_row`, `delete_row`,
`clear_all`, and the Pipe-internal `accumulate_rows` all ship
verbatim, since the journaled op is self-describing. The
destination mutation id derives from `(distributary_id, source
sequence)`, so a crash mid-page reships into the journal's normal
idempotency dedup — the same effectively-once discipline as the
Feed path. Durable progress is `shipped_seq` on the Distributary
row itself, advanced by the lease owner through a lease-fenced
catalog command after the page commits; it survives moves and
owner crashes as authoritative resume progress, the counterpart
of the remote named-Reader frontier a Feed copy leaves on the
source. `SHOW DISTRIBUTARIES` reports `kind`, `target_store`, and
`shipped_seq` for store copies.

Each Distributary carries an epoch-fenced lease like a Pipe compute
lease. The lease owner drives; a remote Reader session open fences the
previous epoch, so a move can never run two drivers over the same
frontier. `SHOW DISTRIBUTARIES` reports `lease_owner` and `lease_epoch`;
`MOVE DISTRIBUTARY LEASE` fails the copy over to another storage-eligible
Node, and `DRAIN STORAGE NODE` plans the move automatically:

The lease owner also publishes a drive report on every state transition
(and once a minute while quiet), so `SHOW DISTRIBUTARIES` answers "is
the copy flowing and if not, why" without Node logs: `run_state`
(`starting`/`copying`/`caught_up`/`stalled`), `copied_records` under
the current lease epoch, `last_copied_at_ns`, the bounded `last_error`
with `last_error_at_ns`, and `reported_at_ns`/`status_stale` so an old
owner's report reads as history, not live evidence, after a move.
`lag_records` is the numeric gap: committed source units the
destination has not yet confirmed — unacknowledged Feed records on the
remote named Reader (resolved through `POST /v1/readers/frontier` on
the source) or unshipped journal sequences for a StateStore copy.
Probes run on report ticks only, so a lag change never churns the
catalog by itself; a failed probe keeps the last figure rather than
guessing zero and reports `lag_probe_error` with the refusal, so a
stalled read stays diagnosable instead of masquerading as zero lag. The report commits through the same epoch fence as the
lease: only the committed owner at the committed epoch may publish, so
a raced move can never let a previous owner overwrite live status.

```wcl
SHOW DISTRIBUTARIES;
MOVE DISTRIBUTARY LEASE mirror.orders TO NODE storage-2;
DROP DISTRIBUTARY mirror.orders;
DROP LINK upstream;
```

The drive loop runs on every Node (`WHITEWATER_DISTRIBUTARY_DRIVE_INTERVAL_MS`,
default 1000ms, minimum 100ms) and acts only on locally-held leases; it
needs `WHITEWATER_ADMIN_API_KEY` for local appends, matching the drain
supervisor's credential. A Link cannot drop while Distributaries use it,
and a target Feed or StateStore cannot drop or erase under an active
Distributary.
On owner loss the Control Plane leader's lease recovery supervisor
(`ComputeLeaseRecoverySupervisor`, shared with Pipe compute leases)
probes the owner through `/health`; after a sustained failure streak it
CASes the lease — epoch bump included — onto the first storage-eligible
survivor, so the copy resumes without an operator `MOVE`. `MOVE` remains
available for deliberate failover and drain planning.


### Role



```sql

CREATE ROLE orderanalytics;

```



## Namespace permissions



```sql

GRANT READ

  ON NAMESPACE orders.*

  TO ROLE orderanalytics;

```



Multiple actions:



```sql

GRANT READ, WRITE

  ON NAMESPACE orders.*

  TO ROLE orderapplication;

```



The root pattern `*` grants an action across every namespace. It is

what binds a Role to Riverbed-wide administration:



```sql

GRANT MANAGE

  ON NAMESPACE *

  TO ROLE platformops;

```





Available v0 actions:



```text

READ

WRITE

MANAGE

```



Namespace `orders.*` matches descendants such as `orders.created` and `orders.eu.created`. An exact namespace without `.*` matches only the exact Feed name.



WCL v0 uses default deny and allow grants. Grants bound to issued
API-key identities enforce on the Feed-named and resource-named
data-plane endpoints: `GET /v1/feeds/records`,
`GET /v1/feeds/records/search`, `GET /v1/feeds/records/lookup`,
`POST /v1/readers/temporary/fetch`, and the Reader session endpoints
(`/v1/readers/open`, `/v1/readers/fetch`, `/v1/readers/ack`,
`/v1/readers/close`) require `read` on the accessed Feed;
`POST /v1/feeds/append` and the Writer session endpoints
(`/v1/writers/append`, `/v1/writers/append-batch`) require `write` on
the target Feed; `manage` implies both. A Writer or Reader declared in
a foreign Domain still authorizes against its Feed's namespace, never
its own name. The configured bootstrap key and `manage`-on-`*`
identities pass every scope. Subscription member endpoints
(`/v1/subscriptions/members/*` plus `GET
/v1/subscriptions/members/state`) require `read` on the
Subscription's source: a Feed-sourced Subscription checks its Feed's
namespace, while a Domain-sourced one needs a spanning grant (`*` or
`{domain}.*`) — an exact-name grant never covers a Domain's member
Feeds; `POST /v1/subscriptions/seek` needs `manage` on the source.
StateStore reads (`/v1/state-stores/lookup`, `/get-by`, `/iterate`)
need `read` and mutations (`/mutate`, `/clear`, `/sync`, `/rebuild`)
need `write` on the store's own name; `POST /v1/indexes/query` needs
`read` on the Index's name. WCL and typed commands scope per
command: declaration and lifecycle (`CREATE FEED`, `DEFINE
STATESTORE`, `DEFINE INDEX`, `CREATE WRITER`/`READER`/`SUBSCRIPTION`/
`PIPE`, `RENAME`, `DROP`, `REBUILD INDEX`, `SEEK`) need `manage`
spanning the resource's Domain plus `manage` on each referenced
source's Domain; `DESCRIBE` needs `read` on the resource's Domain and
`SHOW`/`EXPLAIN ACCESS` need `read` on `*`. RBAC, `CREATE DOMAIN`,
session, placement, movement, and Node commands stay Riverbed-wide.

`DENY` reuses the `GRANT` grammar to fence an action instead of
permitting it:

```sql

DENY READ

  ON NAMESPACE orders.events

  TO ROLE orderanalytics;

```

A covering deny wins over every covering allow, `manage`-implied
coverage, and Riverbed-admin issued identities — the configured
bootstrap key is the only break-glass credential. A `DENY` containing
`manage` fences read, write, and manage on the namespace. Allow and
deny rows coexist on the same `(Role, namespace, actions)` triple so
an exception can be fenced under a broad grant; `SHOW GRANTS` and
`EXPLAIN ACCESS` expose the effect (`matched_denies` lists covering
denies).

`REVOKE` subtracts the listed actions from a Role's grant rows on an
exact namespace — a row that empties is dropped:

```sql

REVOKE READ, WRITE

  ON NAMESPACE orders.events

  FROM ROLE orderanalytics;

```

`REVOKE DENY` removes actions from deny rows the same way, so an
exception fenced earlier can be lifted without rebuilding the Role.
Revoking an action no row contains, an unknown Role, or a namespace
with no grants fails closed.



## Explain access



```sql

EXPLAIN ACCESS

  FOR ROLE orderanalytics

  ACTION READ

  ON FEED orders.created;

```



Example result data:



```json

{

  "allowed": true,

  "role": "orderanalytics",

  "action": "read",

  "feed": "orders.created",

  "matched_grants": [],

  "default": "deny"

}

```



This currently explains catalog grants; it does not authenticate the caller.



## Show resources



```sql

SHOW DOMAINS;

SHOW FEEDS;

SHOW WRITERS;

SHOW READERS;

SHOW SUBSCRIPTIONS;

SHOW ROLES;

SHOW GRANTS;

SHOW API KEYS;

SHOW INDEXES;

SHOW STATESTORES;

SHOW HISTORY POLICIES;

SHOW SCHEMAS;

```



Dropped resources are excluded from `SHOW` results.



## History Policy



A History Policy declares how long a sealed segment stays hot-local,

when retained history expires entirely, and an optional per-range

retained byte ceiling. Every field inherits independently: a Domain's

policy is the default for every Feed it owns, and a Feed override

supplies only the fields it names.



```sql

SET HISTORY POLICY ON DOMAIN orders TIER AFTER 30m EXPIRE AFTER 7d;

SET HISTORY POLICY ON FEED orders.events EXPIRE AFTER 14d;

DROP HISTORY POLICY ON FEED orders.events;

SHOW HISTORY POLICIES;

```



`DESCRIBE DOMAIN|FEED` reports the declared override plus the resolved

`effective_history_policy`. `TIER AFTER` gates when a sealed segment

becomes eligible to tier; `EXPIRE AFTER` and `MAX RETAINED BYTES` are

declared and durable now while their deletion mechanics land with the

retention workstream. Renames keep the policy, drops cascade it, and

empty or all-absent policies refuse — use `DROP` to revert to

inheritance.



## Record schema metadata



A Feed may declare the schema record keys and payloads carry — the

format applications write and readers decode. Storage stays

schema-neutral bytes; the declaration is catalog metadata tooling and

SDKs read to resolve formats without re-declaring types. A Domain

declaration is the inherited default; a Feed override supplies only

the sides it names (`KEY` and `VALUE` inherit independently):



```sql

SET SCHEMA ON DOMAIN orders VALUE JSON SUBJECT 'order-v1';

SET SCHEMA ON FEED orders.events KEY TEXT VALUE PROTOBUF

  SUBJECT 'com.acme.Order' DEFINITION 'syntax = "proto3"; ...';

SET SCHEMA ON FEED orders.events VALUE CUSTOM msgpack;

DROP SCHEMA ON FEED orders.events;

SHOW SCHEMAS;

```



Formats are `JSON`, `JSONSCHEMA`, `AVRO`, `PROTOBUF`, `TEXT`, `BYTES`,

or `CUSTOM <name>`. `DESCRIBE DOMAIN` reports the declared default;

`DESCRIBE FEED` and `SHOW FEEDS` report both the declared `schema` and

the resolved `effective_schema` (null when nothing is declared —

schema-agnostic bytes). Renames keep the declaration, drops cascade

it, and unknown formats or all-absent declarations refuse.



## Issued API-key identities



Beyond the bootstrap `WHITEWATER_ADMIN_API_KEY`, operators issue named

API-key identities that persist in the replicated catalog. Only the

BLAKE3-256 verifier is ever transmitted or stored — compute it from

the caller-held secret and keep the plaintext out of WCL:



```sql

ISSUE API KEY ops.release

  ROLE platformops

  DIGEST <64-digit-blake3-hex>;



-- optional expiry, epoch nanoseconds

ISSUE API KEY ops.temporary

  ROLE platformops

  DIGEST <64-digit-blake3-hex>

  EXPIRES AT 1735689600000000000;



REVOKE API KEY ops.release;

SHOW API KEYS;

```



Issuance is idempotent on an identical digest, Role, and expiry; a

conflicting re-issue while the name is Active is refused. Revoking a

name tombstones it durably, and the name may be re-issued with new

material for rotation. `SHOW API KEYS` reports only a verifier prefix.

An issued identity authorizes Admin API requests when its bound Role

holds `manage` on the root `*` namespace and the identity has not

expired. Domain-scoped Roles authorize the Feed-named data-plane

endpoints above when a grant's namespace pattern covers the request's

Feed for the required action. The catalog is bounded at 512 issued

identities.



## Describe resources



```sql

DESCRIBE DOMAIN orders;

DESCRIBE FEED orders.created;

DESCRIBE WRITER checkout;

DESCRIBE READER audit;

DESCRIBE SUBSCRIPTION orders.billing;

DESCRIBE ROLE orderanalytics;

DESCRIBE INDEX orders.by.customer;

```



## Declare a secondary Index

Secondary Indexes are declared via WCL `CREATE INDEX` or the typed
Control Plane command surface (`POST /v1/admin/commands`), then
inspected via `SHOW INDEXES;` and `DESCRIBE INDEX <name>;`. WCL form:

```sql
CREATE INDEX orders.by.customer ON orders.created
    FIELDS KEY, METADATA 'tenant', JSON 'customer.id';
```

The typed-command equivalent is Domain-scoped, names its source Feed,
and carries the same fields/extractors plus collation and consistency
intent:

```json
{"command": "define_index",
 "name": "orders.by.customer",
 "feed": "orders.created",
 "fields": [
   {"kind": "metadata", "name": "tenant"},
   {"kind": "projection", "extractor": "json.path", "version": 1,
    "field": "customer.id"}],
 "collation": "binary",
 "consistency": "eventual"}
```

`fields` take 1–16 entries of `key`, `metadata`, or versioned
`projection` extractor specs. `collation` defaults to `binary` and
`consistency` to `eventual`; `strict` is accepted as intent.

`CREATE UNIQUE INDEX <name> ON <feed> FIELDS ...` (or `"unique": true`
on the typed command) claims each projected value for exactly one
primary Key. Claims arbitrate by committed order — the replicated
conditional claim is the committed log itself: every replica replays
the same merged committed history, so the earliest committed record
wins identically everywhere. A later record keeps its row but never
resolves through that Index; query rows report `conflicted: true` for
the losing primary instead of silently hiding it. Releasing a claim
does not retroactively promote suppressed rows (they promote when the
row re-applies).

Declared Indexes persist in the replicated catalog and snapshots. The
stage stays `declared` until a rebuild materializes a generation:

```sql
REBUILD INDEX orders.by.customer;
REBUILD INDEXES IN DOMAIN orders;    -- SPACE is accepted as an alias
```

`REBUILD INDEX` moves the definition to `building` with a generation
number; every Data Node then materializes that generation's postings as a
**shadow** — derived posting ids coexist with the serving generation, so
the previous Index state is never mutated mid-rebuild. Each Node resumes
from its durable shadow Cursor across restarts; retained-history gaps or
a missing source Feed refuse the pass explicitly rather than activating a
partial Index. The first Node to consume the committed frontier commits
`CompleteIndexBuild`, which flips `building` to `active` in one majority
commit — readers never observe a partially-activated generation — and
retires prior-generation postings. Concurrent completers are superseded
idempotently. Nodes that activate before building locally keep applying
committed history until their shadow covers the committed
`applied_cursor`.

Index **queries** are served by `GET INDEX` and the typed
`POST /v1/indexes/query` endpoint — both resolve the logical Index name,
select the `active` generation, and answer from materialized postings.
The ingress Node serves locally when it holds the postings; under
`STRICT` a Node still catching up to the activation frontier waits a
bounded `WAIT` (default 500 ms, cap 2000 ms) and otherwise forwards to a
fresher peer — or fails `index_behind` rather than serve stale data.
Physical ranges and replica identity stay internal; the response reports
`applied_cursor`, `target_cursor`, `behind`, and `served_by` for
verifiable freshness.

```sql
GET INDEX orders.by.customer EQ 42, 'acme';
GET INDEX orders.by.region PREFIX 'US' MATCH 'sea' LIMIT 100;
GET INDEX orders.by.score RANGE 0 TO 500 STRICT WAIT 250;
```

Predicates: `EQ` supplies one typed literal per declared field
(comma-separated); `PREFIX` matches leading complete fields plus an
optional `MATCH 'text'` prefix on the next field; `RANGE` bounds the
first field between inclusive `lo TO hi`. Literals are `42` (i64),
`'text'` (quoted, `''` escapes a quote), `TEXT '42'` (force a digit
string to text), `TRUE`/`FALSE`, `NULL`, and `B64 'aGk='` for raw bytes.
`LIMIT` defaults to 256, bounded 1..=1000; result payloads cap at 16 MiB.
A `GET INDEX` statement is read-only and cannot be mixed with mutating
statements in one script; `declared`/`building` Indexes refuse with
`index_not_ready` (HTTP 409) instead of returning a misleadingly empty
result.

`SHOW INDEXES;` and `DESCRIBE INDEX <name>;` report `stage` (`declared`,
`{"building":{"generation":N}}`, or `{"active":{"generation":N}}`) and
`applied_cursor`. `RENAME INDEX` and `DROP INDEX` work on declared
definitions.

## Declare a StateStore

StateStores are declared via WCL `DEFINE STATESTORE` or the typed
command surface (`POST /v1/admin/commands` with `define_state_store`),
then inspected via `SHOW STATESTORES;` and `DESCRIBE STATESTORE <name>;`.
WCL form:

```sql
DEFINE STATESTORE accounts.employees;
DEFINE STATESTORE accounts.employees KEYS department, passport UNIQUE;
DEFINE STATESTORE accounts.tagged FROM FEED accounts.events
    KEYS passport = METADATA 'pp' UNIQUE, department = JSON 'dept';
```

`KEYS` lists up to 10 named secondary lookup keys; `UNIQUE` enforces
one primary row per value (first-committed-wins by journal order),
while non-unique keys map one value to many primaries. On a `FROM FEED`
store every named key needs an `= <extractor>` projection telling replay
how to derive its typed values — `KEY` (the record's Key), `METADATA
'name'`, or `JSON 'dotted.path'`, the same extractor spellings `CREATE
INDEX FIELDS` accepts. Extractors on a manual store are refused: `put`
mutations carry named values directly.

```json
{"command": "define_state_store", "name": "accounts.tagged",
 "source": {"kind": "feed", "feed": "accounts.events"},
 "named_keys": [
   {"name": "passport", "unique": true,
    "extractor": {"kind": "metadata", "name": "pp"}},
   {"name": "department", "unique": false,
    "extractor": {"kind": "projection", "extractor": "json",
                  "version": 1, "field": "dept"}}]}
```

Declared stores commit through the Control Plane majority, persist in
the replicated catalog, and carry an immutable `store_id`; the store is
owned by the Domain of its name while the source Feed may live in
another Domain. Manual stores take journaled
`put_row`/`delete_row`/`clear` mutations over
`POST /v1/state-stores/*`; feed-sourced stores materialize committed
history and refuse direct mutation. `DESCRIBE STATESTORE` reports
`stage` (`declared` or `dropped`); `DROP STATESTORE` tombstones the
definition so the name cannot be recreated, and `SHOW STATESTORES`
excludes dropped definitions.

Rows optionally carry record Metadata — the same writer-supplied
key/value bytes Feed records accept. A `put_row` mutation may include
`metadata_base64` (bounded to 64 entries, 256-byte keys, 64 KiB values)
journaled with the mutation, so every replica applies identical content;
a put replaces the row's metadata wholesale, and omitting it writes a
row without metadata. Feed-sourced stores propagate the source record's
Metadata onto their rows during replay. Every read surface —
`/v1/state-stores/lookup`, `/get-by`, and `/iterate` — returns the row's
`metadata_base64` alongside `created_at_ns` (decimal-string Unix
nanoseconds when the row was created), `updated_at_ns` (decimal-string
Unix nanoseconds of the mutation that last wrote the row), and
`update_count` (monotonic per-row write counter, starting at `1` on
creation and incrementing on each subsequent update), giving rows the
same envelope shape as Feed records plus built-in lifecycle counters.

## Inspect Active Range placement



Placement inspection is an authenticated operator control. Application Writers and Readers do not receive physical topology.



```sql

INSPECT PLACEMENT FOR FEED orders.created;

```



The standard three-Node Riverbed creates one RF3 Active Range at Feed creation. The legacy `TRANSFER ACTIVE RANGE OWNERSHIP` syntax is still recognized but deliberately rejected: metadata-only transfer could promote a follower without verified committed history. Local owner-movement verification exists, but an authenticated live operator cutover is not yet available.



## Storage capacity Nodes



Storage Node registration and retirement are authenticated operator controls. Application Writers and Readers do not receive physical topology.



```sql

REGISTER STORAGE NODE storage-4 AT https://storage-4:7271;

REGISTER STORAGE NODE storage-4 AT https://storage-4:7271 WITH CERT PIN 0123abcd...|fedcba98...;

REGISTER STORAGE NODE storage-4 AT https://storage-4:7271 WITH CAPABILITIES storage,compute,gateway;

REPORT STORAGE NODE storage-4 CAPACITY cpu_cores=8, memory_bytes=17179869184, disk_total_bytes=1099511627776, disk_free_bytes=549755813888, network_mbps=10000, failure_domain='zone-a';

SHOW STORAGE NODES;

RETIRE STORAGE NODE storage-4;

```



Configured Control Plane Nodes seed the eligible storage pool, but the pool is no longer limited to voters. `REGISTER STORAGE NODE` persists a storage-capable Node in the catalog without making it a Control Plane voter. The endpoint becomes the Node's internal-plane address: every Node-to-Node transport (replication, recovery, repair, movement, Subscription progress, pressure sampling) resolves configured voter endpoints first and falls back to the registered catalog record, so a registered Node is reachable without restarting or reconfiguring the voters.



`WITH CERT PIN` declares the Node's internal mTLS certificate fingerprints as blake3-256 hex (64 digits each), separated by `|`. The mTLS listener accepts a peer certificate when its fingerprint is pinned to the Node either in static configuration or in the replicated catalog, and every pin may belong to exactly one Node. Re-registering the same Node and endpoint replaces the pin set so certificates rotate without draining: supply old and new pins while the new certificate rolls out, then re-register with only the new pin once rotation completes. Registering an existing Node with a different endpoint is rejected so a typo cannot silently redirect placement traffic; retire the Node first to change its endpoint.



`WITH CAPABILITIES` declares the Node's data-plane roles as a comma-separated subset of `storage,compute,gateway` (default: all three when the clause is absent). The `storage` role must be present — a Node without it is never a storage registration — and `voter` is rejected because Control Plane membership is configured voter topology, not a self-asserted capability. Re-registering refreshes the descriptor, so a Node's declared roles can change without a restart.



`REPORT STORAGE NODE <id> CAPACITY key=value, ...` commits a Node's self-measured resources into the catalog (fields: `cpu_cores`, `memory_bytes`, `disk_total_bytes`, `disk_free_bytes`, `network_mbps`, `failure_domain`). Nodes emit these automatically on an interval; the command exists for interface parity and testing. Reports for identities the catalog does not know are refused, and a replayed or out-of-order report can never roll the committed measurement backwards.

`SHOW STORAGE NODES` reports each Node's identity, `source` (`configured` or `registered`), endpoint, declared `capabilities`, last committed `capacity` report, current `eligible` flag, and `exclusions` naming why an ineligible Node is excluded (`draining`, `retired`, `storage_undeclared`, `capacity_unreported`, `capacity_stale`, `below_baseline`). Registered eligible Nodes participate in RF3 Active Range placement, which spreads each new Feed's replicas and Append Owner across the widened pool rather than always taking the first three Nodes.



`RETIRE STORAGE NODE` removes an unreferenced Node's eligibility and persists across restart. Retirement is refused while the Node still holds an Active Range assignment; move or drain every placement off the Node first, so scale-in never reduces durability.



### Draining a Node before removal



```sql

DRAIN STORAGE NODE storage-4;

INSPECT DRAIN FOR STORAGE NODE storage-4;

UNDRAIN STORAGE NODE storage-4;

```



`DRAIN STORAGE NODE` persists a draining flag: the Node keeps serving its existing replicas but is immediately excluded from every new placement and from move/replacement targeting. `SHOW STORAGE NODES` reports the `draining` flag alongside `eligible`.



`INSPECT DRAIN FOR STORAGE NODE` is a read-only dry run returning the ordered move list required to vacate the Node — `PREPARE OWNER MOVE` before `PREPARE FOLLOWER MOVE` for owned ranges, `RECOVER SUBSCRIPTION PROGRESS OWNER` before `MOVE SUBSCRIPTION PROGRESS REPLICA` for owned progress shards — plus an `unplannable` list when no eligible replacement exists and a `ready_to_retire` flag once nothing references the Node.



`UNDRAIN STORAGE NODE` clears the flag and restores eligibility. `RETIRE` clears it too, so a fully drained Node can be removed in the same session.



`StorageDrainExecutor` (library) executes the inspected plan one move at a time through the same verified owner/follower and progress-replica machinery used by operator movement — never metadata-only swaps. It re-plans after every committed step, reports completed moves, `unplannable` references, and `ready_to_retire`, so automation can run a bounded drain loop rather than a blind multi-step script.



When the Control Plane is configured and `WHITEWATER_ADMIN_API_KEY` is set, the leader runs `StorageDrainSupervisor` automatically: every few seconds it walks the marked Nodes and executes their plans through `AdminDrainDriver`, which invokes the same admin move endpoints an operator would call. The log reports each completed move, blocked `unplannable` references, and the `safe-to-remove` signal once a Node is fully drained; `RETIRE STORAGE NODE` then completes removal. The supervisor honors a movement disruption budget (`WHITEWATER_DRAIN_MOVE_BUDGET`, default 2): when that many Active Range move plans are already in flight — including plans wedged by a crashed driver — supervised drains wait instead of stacking freezes onto unresolved movement.



## Rename resources



```sql

RENAME FEED orders.created

  TO orders.accepted;

```



The FeedId and physical storage name remain unchanged. Writers and Readers continue to reference the same FeedId.



Other logical identities can also be renamed:



```sql

RENAME WRITER checkout TO checkoutapi;

RENAME READER audit TO complianceaudit;

RENAME SUBSCRIPTION orders.billing TO orders.billingapi;

RENAME ROLE orderanalytics TO businessanalytics;

```



A Domain containing active Feeds cannot currently be renamed. Rename or move its Feeds first.



## Writer sessions



```sql

OPEN WRITER SESSION checkout;

ALLOCATE WRITER SEQUENCE checkout EPOCH 1;

DESCRIBE WRITER checkout;

REVOKE WRITER SESSION checkout EPOCH 1;

```



Opening a new session increments the Writer epoch and fences every previous session. Sequence allocation is persisted by the Control Plane and idempotent when the caller retries with the same request ID. Revoked or stale epochs cannot allocate further sequences.



## Seek Readers



```sql

SEEK READER audit TO BEGINNING;

SEEK READER audit TO NOW;

SEEK READER audit TO CURSOR 'AbGTj_j2...';

```



Seeking one Reader does not affect another Reader.



## Seek Subscriptions



```sql

SEEK SUBSCRIPTION orders.billing TO BEGINNING;

SEEK SUBSCRIPTION orders.billing TO NOW;

SEEK SUBSCRIPTION orders.billing TO TIMESTAMP 1700000000000000000;

SEEK SUBSCRIPTION orders.billing TO CURSOR 'a1b2c3';

```



A Subscription seek repositions the shared durable frontier so the next delivery to any member or declared Pipe starts from the new position — the operational primitive for reprocessing and recovery. `TIMESTAMP <ns>` targets ingest (acceptance) time, matching delivery order. `TO CURSOR <c>` resumes immediately after a delivered record Cursor: it resolves through the range owner, so it works on a single-range source while a split Feed refuses it (one Cursor cannot describe every Active Range position), and an unknown, uncommitted, or foreign-Feed Cursor fails closed. The catalog refuses `SEEK SUBSCRIPTION` with guidance because repositioning resolves real record positions — the data-plane Subscription seek endpoint (`POST /v1/subscriptions/seek`, admin-authenticated) commits it as one fenced progress mutation. It is refused while any member work lease is active (release or let leases expire first), replays idempotently on its request identity, and conflicts when a racing acknowledgement moves the frontier first.



## Drop resources



```sql

DROP READER audit;

DROP SUBSCRIPTION orders.billing;

DROP WRITER checkout;

DROP FEED orders.created;

DROP ROLE orderanalytics;

DROP DOMAIN orders;

```



Safety behavior:



- A Feed with active Writers or Readers cannot be dropped.

- Dropping a Feed does not purge physical history.

- A Domain with active Feeds cannot be dropped.

- Dropping a Role also removes its grants.

- Dropped names remain reserved in v0.



Permanent purge syntax is deliberately absent.



## Complete setup example



```sql

CREATE DOMAIN orders;



CREATE FEED orders.created;



CREATE WRITER checkout

  TO orders.created;



CREATE READER audit

  FROM orders.created

  START AT BEGINNING;



CREATE READER analytics

  FROM orders.created

  START AT NOW;



CREATE ROLE orderapplication;



GRANT READ, WRITE

  ON NAMESPACE orders.*

  TO ROLE orderapplication;



SHOW FEEDS;

SHOW WRITERS;

SHOW READERS;

SHOW GRANTS;



EXPLAIN ACCESS

  FOR ROLE orderapplication

  ACTION WRITE

  ON FEED orders.created;

```



## Parser behavior



- Keywords are case-insensitive.

- Resource names are lowercase and case-sensitive.

- Statements are separated by semicolons.

- Single-quoted values preserve spaces and semicolons.

- Two adjacent single quotes represent one quote inside a quoted value.

- A trailing semicolon is optional.



## Planned language growth



The next useful statements are:



```sql

CREATE SUBSCRIPTION

CREATE PIPE

CREATE API KEY

DENY

REVOKE

SHOW EFFECTIVE PERMISSIONS

EXPLAIN RENAME

READ

TAIL

GET

BEGIN CONTROL

COMMIT

ROLLBACK

```



Control transactions will require replicated metadata consensus. Data-plane append/read and Index queries will continue to use typed protocol APIs on hot paths; WCL is primarily for control, inspection, testing, and administration.

