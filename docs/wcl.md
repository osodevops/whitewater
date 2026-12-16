# Whitewater Control Language (WCL) Reference

Whitewater Control Language (WCL) is the declarative control, governance, and operations language for a Whitewater Riverbed. Every WCL statement compiles into a typed `ControlCommand` and executes through the same OpenRaft-backed `ControlController` used by the typed Admin API, `wwctl`, and all six language SDKs (`Java`, `Rust`, `Go`, `.NET`, `Node.js`, `Python`).

> Looking for a condensed prompt/skill sheet for an AI coding assistant? See [`docs/wcl-ai-guide.md`](./wcl-ai-guide.md).

## Contents

1. [Execution Model & Current Scope](#execution-model--current-scope)
2. [Executing WCL (`wwctl` & HTTP API)](#executing-wcl-wwctl--http-api)
3. [Lexical & Grammar Primitives](#lexical--grammar-primitives)
4. [Domains, Feeds & Cryptographic Erasure](#domains-feeds--cryptographic-erasure)
5. [History Policy & Automatic Retention](#history-policy--automatic-retention)
6. [Legal Holds](#legal-holds)
7. [Record Schemas](#record-schemas)
8. [StateStores](#statestores)
9. [Secondary Indexes](#secondary-indexes)
10. [Writers & Writer Sessions](#writers--writer-sessions)
11. [Readers & Reader Sessions](#readers--reader-sessions)
12. [Subscriptions](#subscriptions)
13. [Managed Pipes (Forward, Enrich & Rolling Windows)](#managed-pipes-forward-enrich--rolling-windows)
14. [Cross-Riverbed Distributaries](#cross-riverbed-distributaries)
15. [Security, RBAC, API Keys & Audit Trail](#security-rbac-api-keys--audit-trail)
16. [Inspection, Rename & Drop Lifecycle](#inspection-rename--drop-lifecycle)
17. [Storage Nodes, Placement & Draining](#storage-nodes-placement--draining)
18. [Complete End-to-End Example](#complete-end-to-end-example)
19. [Planned Language Growth](#planned-language-growth)

---

## Execution Model & Current Scope

- **Authority**: On a standard 3+-Node Riverbed, WCL requests may be sent to any Node; followers forward to the elected Control Plane leader and return `"authority": "control_plane"` only after majority commit. Single-node standalone dev instances report `"authority": "local_prototype"`.
- **Idempotency**: Supply a UUID `request_id` on `/v1/admin/wcl` (the CLI and SDKs generate one automatically) so retries of the same script never double-apply.
- **Per-statement commit**: Multi-statement scripts commit one statement at a time in order and stop on the first error. Atomic multi-statement control transactions (`BEGIN CONTROL ... COMMIT`) are planned, not yet implemented.
- **RBAC enforcement**: Namespace grants and denies (`GRANT`, `DENY`, `REVOKE`) are enforced for issued API-key identities (`ISSUE API KEY ... ROLE ...`) across both control and data-plane endpoints. The bootstrap `WHITEWATER_ADMIN_API_KEY` acts as root administrator.
- **Immutable identity**: Feeds, Domains, StateStores, Readers, Subscriptions, Pipes, and Indexes receive immutable UUIDs. `RENAME` updates the logical name without moving physical files or breaking existing writers/readers/subscriptions.

---

## Executing WCL (`wwctl` & HTTP API)

### Execute over HTTP

```bash
curl -sS -X POST http://127.0.0.1:7071/v1/admin/wcl \
  -H "Authorization: Bearer $WHITEWATER_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"script": "CREATE DOMAIN orders; CREATE FEED orders.events;"}'
```

Response shape:

```json
{
  "revision": 42,
  "authority": "control_plane",
  "warning": "",
  "results": [
    { "statement": "CREATE DOMAIN", "message": "created Domain orders", "data": { "..." : "..." } }
  ]
}
```

### Execute with `wwctl`

`wwctl` is the authenticated Whitewater CLI and interactive WCL shell. It reads `WHITEWATER_ENDPOINT` (default `http://127.0.0.1:7071`) and `WHITEWATER_API_KEY` from the environment or `--endpoint` / `--api-key`.

```bash
# One-shot WCL execution (renders SHOW results as aligned tables by default; use --json for raw JSON)
wwctl -e "SHOW FEEDS;"
wwctl -f setup.wcl
wwctl --json -e "DESCRIBE FEED orders.events;"

# Interactive shell
wwctl
```

#### Intelligent CLI Helpers (Offline & Live)

| Command | Purpose |
|---|---|
| `wwctl validate -e "WCL;"` / `-f file.wcl` | **Offline** WCL syntax checker — parses without a running cluster, summarizes every command, and offers "Did you mean...?" hints on errors. |
| `wwctl cheat [topic]` | **Offline** quick reference (`retention`, `stores`, `pipes`, `subscriptions`, `indexes`, `schemas`, `security`, `nodes`). |
| `wwctl recipe <name> [flags]` | Generate ready-to-run, commented WCL scripts (`retention`, `pipeline`, `store`, `enrich`, `window`, `rbac`, `legal-hold`). Run `wwctl recipe list` for options. |
| `wwctl doctor [--json]` | Live Riverbed health report combining Control Plane status, Operations Advisor (`/v1/admin/diagnostics/explain`), Storage Nodes, and version compatibility. |
| `wwctl read --feed NAME [--tail] [--limit N]` | Ad-hoc temporary Reader fetch (`--payload-only`, `--after`, `--after-event-time-ns`, `--new-only`, `--wait`). |
| `wwctl write --writer NAME --session-epoch N ...` | Append a record using an open Writer session (`--key`, `--payload`, `--payload-file`, `--payload-stdin`, `--metadata`). |

#### Interactive Shell Shortcuts

Inside the `wwctl` REPL, enter multi-line WCL ending in `;` (with `--` comments supported), or use backslash shortcuts:

| Shortcut | Action |
|---|---|
| `\d [kind]` | Instant `SHOW`: `domains`, `feeds`, `stores`, `pipes`, `subs`, `readers`, `writers`, `indexes`, `policies`, `holds`, `schemas`, `nodes`, `roles`, `grants`, `keys`, `links`, `distributaries`, `audit`, `compat`. |
| `\desc KIND NAME` | Shorthand for `DESCRIBE <KIND> <NAME>;`. |
| `\retention [target] [args...]` | No args: `SHOW HISTORY POLICIES;`. One arg: `DESCRIBE` target. With args (e.g. `\retention orders.events 1w 50GiB tier=30m` or `\retention orders.events drop`): sets or drops the History Policy automatically choosing `FEED` vs `DOMAIN`. |
| `\check <WCL>` | Validate syntax locally before executing. |
| `\cheat [topic]` | Print inline syntax reference. |
| `\doctor` | Run the live Riverbed health & Operations Advisor check. |
| `\table` / `\json` | Toggle ASCII table formatting or full JSON output. |
| `\g` / `\clear` / `\help` / `\quit` | Execute buffered statement, clear buffer, show help, exit. |

---

## Lexical & Grammar Primitives

| Primitive | Format & Rules | Examples |
|---|---|---|
| **Keywords** | Case-insensitive (`CREATE`, `create`, `Create` are identical). Uppercase is conventional. | `CREATE FEED`, `SET HISTORY POLICY` |
| **Statements** | Separated by `;` outside single quotes. Trailing `;` is optional on the final statement in `/v1/admin/wcl`, required in interactive `wwctl` (or use `\g`). | `SHOW DOMAINS; SHOW FEEDS;` |
| **Line comments** | `--` outside single quotes ignores the remainder of the line. `--` inside `'...'` is preserved verbatim. | `-- 1-week retention` |
| **Quoted strings** | Single-quoted `'...'`. Escape a literal single quote by doubling it (`''`). | `'case ''42'' -- hold'` |
| **Dotted names** | Lowercase dotted segments matching `^[a-z][a-z0-9]*(\.[a-z][a-z0-9]*)*$`, max 512 bytes. A Domain name is the prefix; resources inside a Domain use `<domain>.<name>`. | `orders`, `orders.events`, `crm.customers` |
| **Durations** | Positive integer + unit: `ms`, `s`, `m`, `h`, `d`, `w` (`1w` = `7d`). Zero or overflow refuses. | `500ms`, `30s`, `5m`, `2h`, `14d`, `1w` |
| **Byte sizes** | Positive unsigned integer (raw bytes) or integer + IEC/SI suffix (case-insensitive): `B`, `KB`, `KiB`, `MB`, `MiB`, `GB`, `GiB`, `TB`, `TiB`. | `65536`, `256KiB`, `512MiB`, `50GiB`, `1TB` |
| **Field specs** | `KEY`, `METADATA '<name>'`, or `JSON '<dot.path>'` — shared by Indexes, Feed-sourced StateStores, and Pipes. | `KEY`, `METADATA 'region'`, `JSON 'customer.id'` |
| **Start positions** | `BEGINNING`, `NOW`, `TIMESTAMP <signed-epoch-ns>`, or `CURSOR '<opaque-token>'`. | `START AT BEGINNING`, `START AT TIMESTAMP 1735689600000000000` |
| **StateStore keyword** | `STATESTORE` and `STATE-STORE` are interchangeable everywhere; `CREATE STATESTORE` is an alias for `DEFINE STATESTORE`; `SHOW STATE-STORES` aliases `SHOW STATESTORES`. | `CREATE STATESTORE ...`, `DEFINE STATESTORE ...` |

---

## Domains, Feeds & Cryptographic Erasure

### `CREATE DOMAIN`

Creates an administrative namespace that owns Feeds, StateStores, Readers, Subscriptions, Pipes, Indexes, default History Policies, and default Record Schemas. (`CREATE SPACE` is retained as a compatibility alias.)

```sql
CREATE DOMAIN orders;
CREATE SPACE legacy; -- compatibility alias for CREATE DOMAIN
```

- **Defaults & rules**: Domain names must be unique active dotted names. Creating a Domain does not create any Feeds.
- **Failure modes**: Refuses if an active Domain/Space with the same name already exists or if the name violates dotted-name rules.

### `CREATE FEED`

Creates an immutable, key-ordered temporal event stream inside an existing Domain. Feed creation **never** asks for partition counts or physical placement — Whitewater manages internal RF3 Active Ranges automatically.

```sql
CREATE FEED orders.events;
CREATE FEED orders.pii ENCRYPTED;
```

- **`ENCRYPTED`**: Mints a per-Feed Data Encryption Key (DEK) deterministically replicated across Control Plane nodes. Sealed segments encrypt with `XChaCha20-Poly1305` using a deterministic `BLAKE3(dek || feed || range || generation || segment)` nonce so manifest digests bind ciphertext identically across RF3 replicas and object-store uploads deduplicate cleanly. Plaintext local cache is bounded to 4 spans.
- **Domain subscriptions**: Creating a Feed inside a Domain automatically attaches it (in the same catalog commit) to any existing Domain-wide Subscriptions (`FROM DOMAIN <domain>`) starting at its first retained record.
- **Failure modes**: Refuses if the owning Domain does not exist, if an active Feed already holds that name, or if an unknown flag follows the name.

### `ERASE FEED`

Performs irreversible **cryptographic erasure** of a Feed.

```sql
ERASE FEED orders.pii;
```

- **Enforcement**: Destroys the Feed's DEK in the replicated catalog so all local and tiered ciphertext becomes permanently unreadable, and triggers the background retention sweep on every storage Node to purge local range directories and remote tiered objects.
- **Read behavior after erasure**: Any read against an erased Feed fails closed with a non-retryable `FeedErased` error (never reported as corruption).
- **Failure modes**: Refuses if the Feed has an active **Legal Hold** (`SET LEGAL HOLD ON FEED ...`), if the Feed is targeted by an active Distributary, or if the Feed does not exist.

---

## History Policy & Automatic Retention

A **History Policy** controls three independent lifecycle dimensions for sealed Feed segments:

1. **`TIER AFTER <dur>`** — hot-local duration before a sealed segment becomes eligible to offload to configured object storage.
2. **`EXPIRE AFTER <dur>`** — time-based retention bound; sealed history older than this duration is deleted automatically.
3. **`MAX RETAINED BYTES <size>`** — per-range retained-history byte ceiling; oldest sealed spans are deleted first until survivors fit within the budget.

### Syntax

```sql
-- Domain default: every Feed in `orders` inherits 30m hot local + 1 week retention
SET HISTORY POLICY ON DOMAIN orders TIER AFTER 30m EXPIRE AFTER 1w;

-- Feed override: inherits TIER AFTER 30m from Domain, overrides expiry and adds size cap
SET HISTORY POLICY ON FEED orders.events EXPIRE AFTER 14d MAX RETAINED BYTES 50GiB;

-- Remove Feed override so it reverts to Domain inheritance
DROP HISTORY POLICY ON FEED orders.events;

-- Inspect all declared policies (and resolved effective_history_policy via DESCRIBE)
SHOW HISTORY POLICIES;
DESCRIBE FEED orders.events;
```

### Inheritance & Safe Defaults

- Every dimension inherits **independently**: a Feed policy overrides only the fields it explicitly specifies and inherits any omitted fields from its owning Domain.
- **Safe default (absent everywhere)**: sealed segments are eligible to tier immediately and **history never expires**. Data is never deleted automatically unless an operator explicitly configures `EXPIRE AFTER` or `MAX RETAINED BYTES`.
- At least one clause (`TIER AFTER`, `EXPIRE AFTER`, or `MAX RETAINED BYTES`) must be provided; all durations and byte sizes must be positive. Use `DROP HISTORY POLICY` to revert to inheritance.
- Renaming a Domain or Feed preserves its History Policy (keyed on immutable UUID); dropping cascades it.

### Automatic Node-Side Enforcement

Every storage Node runs a **retention sweep on every background tick** — whether or not an object store is configured — across both live in-memory Active Range stores and unopened range directories:

1. **Contiguous-prefix, segment-granular deletion**: Only *sealed* segments are eligible; the active open segment never partially expires. Deletion always advances as one contiguous prefix from the oldest sealed segment forward so middle holes never appear.
2. **Replica-identical expiry decisions**: Time expiry compares `manifest.last_ingest_time_ns + expire_after_ns < now` (keyed on the segment's newest record ingest timestamp), so all RF3 replicas evaluate the exact same segments without cross-Node coordination.
   - *Practical implication*: Because a segment expires only after it has sealed **and** its newest record passes `EXPIRE AFTER`, records can live slightly past the declared bound (segment fill time + up to one sweep tick).
3. **Crash-safe deletion order**:
   1. Write self-proving tombstone markers (`segment-retention-<seg>.json`) carrying the reason (`Expired` or `Budget`).
   2. Advance and persist the durable `retained_from_position` floor.
   3. Delete local segment/checkpoint/tier-marker files and any tiered remote objects (missing files are ignored so retries are idempotent).
   4. Recovery tolerates missing leading segments **only** when a valid tombstone marker proves intentional deletion — real corruption still fails closed.
4. **Read behavior after expiry**:
   - Reads resuming at a Cursor or position strictly below `retained_from_position` fail closed with a non-retryable `RetentionExpired` error reporting the new floor.
   - Open-ended reads (`Beginning`) clamp cleanly to `retained_from_position`.
   - Rebuilding a Secondary Index whose source history has aged past retention fails closed with an explicit error.
5. **Legal Hold protection**: Any Feed under an active Legal Hold is skipped completely by both time expiry and byte-budget trimming.

---

## Legal Holds

A **Legal Hold** freezes all physical destruction of a Feed's retained history for compliance, audit, or litigation preservation.

```sql
SET LEGAL HOLD ON FEED orders.events REASON 'litigation-2026-case-42';
SET LEGAL HOLD ON FEED orders.audit;
SHOW LEGAL HOLDS;
DESCRIBE FEED orders.events;
DROP LEGAL HOLD ON FEED orders.events;
```

- **Enforcement**: While a Legal Hold is active on a Feed, Whitewater blocks:
  - time-based retention (`EXPIRE AFTER`)
  - size-based retention (`MAX RETAINED BYTES`)
  - `DROP FEED`
  - `ERASE FEED`
- **Reason**: `REASON '<text>'` is optional; if supplied it must be non-empty. Setting a Legal Hold on a Feed that already has one updates the reason idempotently.
- **Visibility**: `SHOW LEGAL HOLDS` lists every active hold; `DESCRIBE FEED` embeds the active hold state. Once dropped with `DROP LEGAL HOLD ON FEED <name>`, the next retention sweep resumes normal expiry.

---

## Record Schemas

Record schemas attach typed key and value format metadata to a Domain or Feed without coupling storage (storage remains schema-neutral bytes). SDKs and tooling read `effective_schema` to decode records and enforce compatibility.

```sql
SET SCHEMA ON DOMAIN orders VALUE JSON SUBJECT 'order-v1';

SET SCHEMA ON FEED orders.events
  KEY TEXT
  VALUE PROTOBUF SUBJECT 'com.acme.Order' DEFINITION 'syntax = "proto3"; message Order { string id = 1; }';

SET SCHEMA ON FEED orders.binary VALUE CUSTOM msgpack;

DROP SCHEMA ON FEED orders.events;
SHOW SCHEMAS;
```

- **Supported formats**: `JSON`, `JSONSCHEMA`, `AVRO`, `PROTOBUF`, `TEXT`, `BYTES`, or `CUSTOM <name>` (1–128 lowercase `[a-z0-9._-]`).
- **Inheritance**: `KEY` and `VALUE` inherit independently from the owning Domain. `DESCRIBE FEED` and `SHOW FEEDS` report both declared `schema` and resolved `effective_schema` (`null` when undeclared).
- **Failure modes**: All-absent declarations, unknown formats, or invalid `CUSTOM` names refuse. Use `DROP SCHEMA` to revert to inheritance.

---

## StateStores

A **StateStore** is a durable, RF3-replicated, Fjall-backed key-value store queryable from any Node without client-side co-partitioning or local embedded state. Every row carries a simple primary key, payload bytes, optional user `metadata`, and built-in envelope fields (`created_at_ns`, `updated_at_ns`, `update_count`, `applied_cursor`).

Both `CREATE STATESTORE` and `DEFINE STATESTORE` (as well as `STATE-STORE`) are identical.

```sql
-- Manual StateStore with unique and non-unique secondary named keys
CREATE STATESTORE crm.customers KEYS email UNIQUE, region;

-- Feed-sourced StateStore projecting named keys from each committed record
DEFINE STATESTORE orders.latest FROM FEED orders.events
  KEYS customer_id = JSON 'customer.id', status = METADATA 'status', order_key = KEY UNIQUE;

-- Plain StateStore (primary key lookup & iteration only)
CREATE STATESTORE ops.flags;
```

- **Manual vs Feed-sourced**:
  - **Manual** (no `FROM FEED`): updated directly via `/v1/state-stores/mutate` (SDK `store.put` / `store.delete`). Secondary named keys declare only `<name> [UNIQUE]` — callers supply scalar values (`Null`, `Bool`, `I64`, `Text`, `Bytes`) on each `put`.
  - **Feed-sourced** (`FROM FEED <feed>`): materialized from the source Feed's committed records. Named keys declare `<name> = <IndexFieldSpec> [UNIQUE]` (`KEY`, `METADATA '<name>'`, or `JSON '<path>'`).
- **Key bounds & simplicity**: Up to 10 named secondary keys per StateStore, declared at creation time. Named keys hold strictly simple scalar values (`IndexValue`), and SDKs keep primary keys simple (`String` / `byte[]` / scalar types — not arbitrary serialized class instances) for exact deterministic byte lookups.
- **Window Pipe StateStores**: A StateStore targeted by a rolling-window Pipe must declare non-unique named keys `key` and `pane`: `CREATE STATESTORE orders.panes KEYS key, pane;`.

---

## Secondary Indexes

Secondary Indexes provide persisted, replicated `EQ`, `PREFIX`, and `RANGE` queries directly over committed Feed records.

### Declaring & Rebuilding

```sql
CREATE INDEX orders.bycustomer ON orders.events
  FIELDS JSON 'customer.id', METADATA 'region';

CREATE UNIQUE INDEX orders.bykey ON orders.events
  FIELDS KEY;

REBUILD INDEX orders.bycustomer;
REBUILD INDEXES IN DOMAIN orders;
```

- Up to 16 field projections per Index (`KEY`, `METADATA '<name>'`, `JSON '<path>'`).
- Collation defaults to `binary` (bytewise UTF-8) and read consistency defaults to `eventual` unless `STRICT` is requested at query time.
- `REBUILD INDEX` replays retained Feed history into a fresh build; it fails closed if source history was dropped or expired below retention.

### Querying with `GET INDEX`

```sql
GET INDEX orders.bycustomer EQ 'cust-42' LIMIT 20;
GET INDEX orders.bycustomer EQ 'cust-42', 'eu-west' STRICT WAIT 1000;
GET INDEX orders.bycustomer PREFIX 'cust-' MATCH '42' LIMIT 50;
GET INDEX orders.bycustomer RANGE 100 TO 500 LIMIT 100;
```

- **Literals**: bare signed integers parse as `I64`; `TRUE`/`FALSE`/`NULL` map to bool/null; `B64 '<base64>'` decodes `Bytes`; `TEXT '<value>'` forces `Text` (useful for numeric strings like `TEXT '00123'`); all other tokens/strings parse as `Text`.
- **Consistency flags**: `STRICT` requires the serving replica to have applied through the current committed frontier; `WAIT <ms>` bounds how long `STRICT` waits for catch-up before returning `409 index_behind`.
- **Limitation**: Open-ended `MIN`/`MAX` range bounds are rejected in WCL — use the typed HTTP/SDK Index query API when one bound is unbounded.

---

## Writers & Writer Sessions

```sql
CREATE WRITER orders.checkout TO orders.events;
OPEN WRITER SESSION orders.checkout;
ALLOCATE WRITER SEQUENCE orders.checkout EPOCH 1;
REVOKE WRITER SESSION orders.checkout EPOCH 1;
```

- `CREATE WRITER` binds an immutable Writer identity to a Feed's `FeedId` (survives Feed renames).
- `OPEN WRITER SESSION` increments the Writer's monotonic `session_epoch`, fencing any earlier session, and returns the Feed's initial `route_epoch` + `range_routes` for owner-direct batching.
- `REVOKE WRITER SESSION ... EPOCH <n>` explicitly closes and fences session epoch `<n>`.

---

## Readers & Reader Sessions

Standalone **Readers** own independent durable acknowledged Cursors on a single Feed.

```sql
CREATE READER orders.audit FROM orders.events;
CREATE READER orders.live FROM orders.events START AT NOW;
CREATE READER orders.replay FROM orders.events START AT TIMESTAMP 1735689600000000000;
CREATE READER orders.resume FROM orders.events START AT CURSOR 'AbGTj_j2...';

OPEN READER SESSION orders.audit;              -- defaults to CAPACITY 64
OPEN READER SESSION orders.audit CAPACITY 256; -- bounded 1..=10000
CLOSE READER SESSION orders.audit EPOCH 2;

SEEK READER orders.audit TO BEGINNING;
SEEK READER orders.audit TO NOW;
SEEK READER orders.audit TO TIMESTAMP 1735689600000000000;
SEEK READER orders.audit TO CURSOR 'AbGTj_j2...';
```

- If `START AT` is omitted, Readers default to `START AT BEGINNING`.
- `FROM DOMAIN <domain>` is rejected for standalone Readers — use a `SUBSCRIPTION` for Domain-wide consumption.
- `SEEK READER` resets acknowledged/delivered progress and fences any open session on that Reader.

---

## Subscriptions

A **Subscription** owns shared, durable RF3 acknowledged progress across cooperating worker Members — scaling workers up or down via deterministic per-Key work windows (`KeyToken % 256`) with zero Kafka-style stop-the-world consumer-group rebalances.

```sql
-- Single-Feed Subscription with delayed delivery and retry quarantine
CREATE SUBSCRIPTION orders.workers FROM orders.events
  START AT BEGINNING
  DELIVERY DELAY 30s
  MAX DELIVERY ATTEMPTS 5 THEN QUARANTINE;

-- Skip poison records instead of quarantining
CREATE SUBSCRIPTION orders.metrics FROM orders.events
  START AT NOW
  MAX DELIVERY ATTEMPTS 3 THEN SKIP;

-- Domain-wide Subscription (tracks every current and future Feed in `orders`)
CREATE SUBSCRIPTION orders.all FROM DOMAIN orders
  START AT BEGINNING;

-- Reposition shared Subscription progress
SEEK SUBSCRIPTION orders.workers TO BEGINNING;
SEEK SUBSCRIPTION orders.workers TO NOW;
```

- **`FROM DOMAIN <domain>`**: Attaches existing Domain Feeds at the declared `START AT` policy, and automatically attaches newly created Feeds in the same catalog commit starting at their first retained record. Renames preserve membership by immutable `FeedId`; moving or dropping a Feed drains/fences only that Feed without pausing others. `DESCRIBE SUBSCRIPTION` reports per-Feed `member_feeds` states (`active`, `draining`, `blocked`).
- **`DELIVERY DELAY <dur>`**: Holds records back until `ingest_time_ns + delay <= now` server-side (zero client polling hacks).
- **`MAX DELIVERY ATTEMPTS <n> THEN QUARANTINE|SKIP`**: Bounds redelivery attempts (counted by reclaimed lease epochs, never clean acks). If `THEN ...` is omitted, defaults to `QUARANTINE`. Quarantined positions remain inspectable and releasable via seek/replay; `SKIP` commits a final disposition. Zero attempts is refused.

---

## Managed Pipes (Forward, Enrich & Rolling Windows)

A **Pipe** is a server-driven, exactly-once effect pipeline reading from an in-Domain Subscription and writing to a target Feed or StateStore. Pipe endpoints (output Feed, lookup StateStore, quarantine Feed, emit Feed) may reference resources in **any Domain**.

### 1. Forward Pipe

Relays records from a Subscription into an output Feed inside an atomic effect boundary.

```sql
CREATE PIPE orders.relay
  FROM SUBSCRIPTION orders.workers
  TO FEED analytics.orderscopy;
```

### 2. Enrich Pipe

Joins each incoming record against a StateStore by business Key (primary key or secondary `NAMED` key) with **zero co-partitioning**, stamping `enrich.payload`, `enrich.matched` (`"true"`/`"false"`), and `enrich.seq` onto the output record's Metadata.

```sql
CREATE PIPE orders.enrich
  FROM SUBSCRIPTION orders.workers
  TO FEED orders.enriched
  ENRICH STATESTORE crm.customers STRICT NAMED 'email'
  BY JSON 'customer_email'
  MISS QUARANTINE orders.enrichdlq;
```

| Clause | Default | Behavior |
|---|---|---|
| `STRICT` | `Latest` (omitted) | Requires the serving StateStore replica to have applied through its committed frontier; retries drive rather than journaling a stale lookup. |
| `NAMED '<key>'` | primary key | Looks up via a declared secondary named key on the StateStore instead of primary key. |
| `BY <spec>` | *(required)* | Projects the lookup key from each record (`KEY`, `METADATA '<name>'`, or `JSON '<path>'`). |
| `MISS DROP` | forward (`enrich.matched=false`) | Consumes unmatched/unprojectable records without emitting. |
| `MISS QUARANTINE <feed>` | forward (`enrich.matched=false`) | Routes unmatched records to `<feed>` stamped `enrich.quarantine=true` inside the same atomic effect. |

### 3. Rolling-Window Pipe

Maintains exact trailing duration-`window` aggregates (`(pane_end - window, pane_end]`) per business Key in a target StateStore (which must declare non-unique named keys `key` and `pane`).

```sql
CREATE PIPE orders.hourly
  FROM SUBSCRIPTION orders.workers
  TO STATESTORE orders.hourlypanes
  WINDOW 1h EVENT
  WATERMARK 5m GRACE 30s
  EXPIRE 2h
  LIMIT KEYS 256 LIMIT BYTES 128KiB
  BY JSON 'customer_id' SUM JSON 'amount'
  EMIT TO FEED orders.hourlytotals;
```

| Clause | Rules & Behavior |
|---|---|
| `WINDOW <dur> [EVENT\|INGEST]` | Required duration (`ms\|s\|m\|h\|d\|w`). Clock defaults to `EVENT` (`event_time_ns`); `INGEST` uses `ingest_time_ns`. |
| `MAX_LATE <dur>` | *(Event clock only; mutually exclusive with `WATERMARK`.)* Records arriving more than `MAX_LATE` behind their `event_time_ns` quarantine into a countable per-group row under sentinel pane `-1`. |
| `WATERMARK <dur> [GRACE <dur>]` | *(Event clock only; mutually exclusive with `MAX_LATE`.)* Commits a durable monotone horizon `max(event_time) - WATERMARK`. Panes close once horizon passes `pane_end`. Late events within `horizon <= pane_end + GRACE` revise and re-emit with incremented `revision`; events past `GRACE` on every member window quarantine under pane `-1`. |
| `EXPIRE <dur>` | Deletes closed pane rows and revision markers once `pane_end + EXPIRE` is behind the ingest/wall clock. Must exceed `MAX_LATE` or `GRACE` when paired. |
| `LIMIT KEYS <n>` | Caps distinct active group keys (`1..=512`). Overflow accumulates into shared sentinel `__keycap__` under pane `-1`. |
| `LIMIT BYTES <size>` | Caps accounted pane-state bytes (`1..=256KiB`, supports `KiB`/`KB`/etc.). Admission is all-or-nothing per record; overflow accumulates into `__bytecap__` under pane `-1`. |
| `BY <spec> (COUNT \| SUM <spec> \| AVG <spec>)` | Grouping projection and aggregation function. |
| `EMIT TO FEED <feed>` | *(Requires `MAX_LATE` or `WATERMARK`.)* Atomically publishes closed pane JSON (`{group, pane, pane_start_ns, pane_end_ns, window_start_ns, window_end_ns, count, sum, average, store_seq, revision}`) to `<feed>` and deletes the closed pane row. |

### Pipe Lifecycle & Compute Leases

```sql
PAUSE PIPE orders.hourly;
RESUME PIPE orders.hourly;
MOVE PIPE COMPUTE LEASE orders.hourly TO NODE node-2;
-- `LEASE` is optional: `MOVE PIPE COMPUTE orders.hourly TO NODE node-2;` also works
```

---

## Cross-Riverbed Distributaries

A **Riverbed Link** defines a remote Whitewater Riverbed connection (credentials are referenced by environment variable name — never stored as plaintext in WCL), and a **Distributary** continuously replicates a remote Feed or manual StateStore into a local target.

```sql
CREATE RIVERBED LINK dr
  AT 'https://dr-1.internal:7071,https://dr-2.internal:7071'
  WITH KEY ENV WHITEWATER_DR_API_KEY;

CREATE DISTRIBUTARY orders.drfeed
  FROM LINK dr FEED orders.events INTO orders.events;

CREATE DISTRIBUTARY crm.drcustomers
  FROM LINK dr STATE-STORE crm.customers INTO crm.customers;

MOVE DISTRIBUTARY LEASE orders.drfeed TO NODE node-2;

SHOW LINKS;
SHOW DISTRIBUTARIES;
DROP DISTRIBUTARY orders.drfeed;
DROP LINK dr;
```

- Target Feeds or StateStores under an active Distributary cannot be dropped or erased until the Distributary is dropped.

---

## Security, RBAC, API Keys & Audit Trail

### Roles & Namespace Permissions

Permissions apply to dotted namespace patterns (`*`, `orders.*`, `orders.events`) for actions `READ`, `WRITE`, and `MANAGE`. Explicit `DENY` rules always win over `GRANT` (allow) rules.

```sql
CREATE ROLE orders.app;

GRANT READ, WRITE ON NAMESPACE orders.* TO ROLE orders.app;
DENY WRITE ON NAMESPACE orders.audit TO ROLE orders.app;

-- Remove an allow grant or a deny grant
REVOKE WRITE ON NAMESPACE orders.* FROM ROLE orders.app;
REVOKE DENY WRITE ON NAMESPACE orders.audit FROM ROLE orders.app;

-- Explain effective decision and matching rules
EXPLAIN ACCESS FOR ROLE orders.app ACTION WRITE ON FEED orders.events;

SHOW ROLES;
SHOW GRANTS;
```

### Issued API-Key Identities

Operators issue named API keys bound to a Role. **Only the 64-hex BLAKE3-256 verifier digest** is ever sent in WCL or persisted in the catalog — the plaintext secret stays with the caller.

```sql
ISSUE API KEY orders.checkoutsvc
  ROLE orders.app
  DIGEST 0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef;

ISSUE API KEY orders.tempjob
  ROLE orders.app
  DIGEST fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210
  EXPIRES AT 1893456000000000000;

REVOKE API KEY orders.tempjob;
SHOW API KEYS;
```

- Catalog cap: 512 issued identities. Re-issuing an active name with identical `(role, digest, expires_at_ns)` is idempotent; conflicting re-issue refuses. Revoking tombstones the key and allows clean rotation under the same name.

### Audit Trail

```sql
SHOW AUDIT EVENTS;
SHOW AUDIT EVENTS LIMIT 50;
```

Returns newest-first administrative audit events from the bounded catalog trail.

---

## Inspection, Rename & Drop Lifecycle

### `SHOW` (All 20 Catalog Surfaces)

```sql
SHOW DOMAINS;           -- alias: SHOW SPACES
SHOW FEEDS;
SHOW STATESTORES;       -- alias: SHOW STATE-STORES
SHOW INDEXES;
SHOW WRITERS;
SHOW READERS;
SHOW SUBSCRIPTIONS;
SHOW PIPES;
SHOW LINKS;
SHOW DISTRIBUTARIES;
SHOW ROLES;
SHOW GRANTS;
SHOW API KEYS;
SHOW HISTORY POLICIES;
SHOW LEGAL HOLDS;
SHOW SCHEMAS;
SHOW STORAGE NODES;
SHOW COMPATIBILITY;
SHOW AUDIT EVENTS LIMIT 25;
```

### `DESCRIBE`, `RENAME` & `DROP`

Valid `<KIND>` values: `DOMAIN` (`SPACE`), `FEED`, `STATESTORE` (`STATE-STORE`), `INDEX`, `WRITER`, `READER`, `SUBSCRIPTION`, `PIPE`, `ROLE`, `LINK`, `DISTRIBUTARY`.

```sql
DESCRIBE DOMAIN orders;
DESCRIBE FEED orders.events;
DESCRIBE STATESTORE crm.customers;
DESCRIBE SUBSCRIPTION orders.workers;
DESCRIBE PIPE orders.hourly;

RENAME FEED orders.events TO orders.v2;
RENAME READER orders.audit TO orders.compliance;

DROP PIPE orders.hourly;
DROP SUBSCRIPTION orders.workers;
DROP STATESTORE orders.hourlypanes;
DROP FEED orders.v2;
DROP DOMAIN orders;
```

- `RENAME` updates only the logical name; immutable UUIDs, physical storage paths, Writer bindings, Reader/Subscription progress, History Policies, Legal Holds, and Schemas stay attached.
- `DROP FEED` tombstones catalog metadata (and refuses while a Legal Hold or active Distributary holds the Feed). Use `ERASE FEED` on an `ENCRYPTED` Feed for immediate cryptographic destruction and purge.

---

## Storage Nodes, Placement & Draining

```sql
-- Inspect Active Range replica placement for a Feed
INSPECT PLACEMENT FOR FEED orders.events;

-- Register a Node with optional mTLS cert pins (pipe-separated) and capability roles
REGISTER STORAGE NODE store-4 AT http://store-4:7071
  WITH CAPABILITIES storage, compute
  WITH CERT PIN sha256:aaaa...|sha256:bbbb...;

-- Operator capacity report (used in tests/offline modeling; live Nodes self-report)
REPORT STORAGE NODE store-4 CAPACITY
  cpu_cores=16, memory_bytes=68719476736, disk_total_bytes=1099511627776,
  disk_free_bytes=800000000000, network_mbps=10000, failure_domain='az-a';

-- Safe drain lifecycle before removing a Node
DRAIN STORAGE NODE store-4;
INSPECT DRAIN FOR STORAGE NODE store-4;
-- Wait until safe_to_remove is true, then retire:
RETIRE STORAGE NODE store-4;

-- Abort a drain and return the Node to active service
UNDRAIN STORAGE NODE store-4;
```

- `DRAIN STORAGE NODE` vacates Active Range replicas, Subscription progress replicas, Pipe compute leases, and Distributary leases cleanly with SLO-aware movement throttling. `RETIRE STORAGE NODE` refuses if the Node still holds any active ownership or replica.
- `TRANSFER ACTIVE RANGE OWNERSHIP FOR FEED <feed> TO <node>` exists strictly as a legacy test/bootstrap command — in production, range movement uses verified frozen-boundary CAS cutovers driven by the drain supervisor and `/v1/admin/ranges/*`.

---

## Complete End-to-End Example

```sql
-- 1. Domain, Feeds, and automatic 1-week retention + 50GiB cap
CREATE DOMAIN orders;
CREATE FEED orders.events;
CREATE FEED orders.enriched;
CREATE FEED orders.dlq;
CREATE FEED orders.pii ENCRYPTED;

SET HISTORY POLICY ON DOMAIN orders TIER AFTER 30m EXPIRE AFTER 1w;
SET HISTORY POLICY ON FEED orders.events EXPIRE AFTER 14d MAX RETAINED BYTES 50GiB;
SET LEGAL HOLD ON FEED orders.pii REASON 'soc2-audit-2026';

-- 2. Record schema metadata
SET SCHEMA ON DOMAIN orders VALUE JSON SUBJECT 'orders-v1';

-- 3. Manual StateStore and Secondary Index
CREATE STATESTORE orders.customers KEYS email UNIQUE, region;
CREATE INDEX orders.bycustomer ON orders.events FIELDS JSON 'customer_id';

-- 4. Writer, Subscription with retry quarantine, and Enrich Pipe
CREATE WRITER orders.checkout TO orders.events;
CREATE SUBSCRIPTION orders.enrichersub FROM orders.events
  START AT BEGINNING
  DELIVERY DELAY 5s
  MAX DELIVERY ATTEMPTS 5 THEN QUARANTINE;

CREATE PIPE orders.enricher
  FROM SUBSCRIPTION orders.enrichersub
  TO FEED orders.enriched
  ENRICH STATESTORE orders.customers STRICT BY JSON 'customer_id'
  MISS QUARANTINE orders.dlq;

-- 5. Least-privilege RBAC
CREATE ROLE orders.service;
GRANT READ, WRITE ON NAMESPACE orders.* TO ROLE orders.service;
DENY WRITE ON NAMESPACE orders.pii TO ROLE orders.service;
EXPLAIN ACCESS FOR ROLE orders.service ACTION WRITE ON FEED orders.events;
```

---

## Planned Language Growth

Statements not yet in WCL (tracked on the post-v1.0 roadmap):

- **Atomic multi-statement control transactions** (`BEGIN CONTROL ... COMMIT / ROLLBACK`)
- **Stream-to-stream join & session-window Pipe clauses**
- **Ad-hoc data-plane inspection shortcuts** (`READ` / `TAIL` directly in WCL; currently served by `wwctl read` and `/v1/readers/temporary/fetch`)
- **Effective permission rollups across all Feeds for a Role** (`SHOW EFFECTIVE PERMISSIONS FOR ROLE <name>`)
