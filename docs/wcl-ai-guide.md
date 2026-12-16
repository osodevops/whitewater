# AI Coding Skill: Whitewater Control Language (WCL)

> **Purpose**: Drop this document into an AI coding assistant's context (system prompt, skill file, or RAG corpus) to give it complete, exact competence for writing, reviewing, and troubleshooting Whitewater Control Language (WCL) scripts.
> For the full operator manual, see [`docs/wcl.md`](./wcl.md).

---

## 1. Mental Model & Non-Negotiable Rules

When writing WCL, internalize these Whitewater invariants — **never** import Kafka concepts:

1. **Hierarchy**: `riverbed -> domain -> feed -> key -> cursor -> subscription`.
   - Never specify partition counts, replication factors, consumer groups, offsets, or compacted topics. Whitewater manages RF3 Active Ranges, splits, merges, and key-affinity routing internally.
   - Resource names inside a Domain are always `<domain>.<name>` matching `^[a-z][a-z0-9]*(\.[a-z][a-z0-9]*)*$` (lowercase ASCII alphanumeric + dots, max 512 bytes — **no hyphens or uppercase** in dotted resource names, except Storage Node IDs which allow hyphens like `store-4`).
2. **History vs. Current State**:
   - **Feed** = immutable temporal event log. Retention deletes oldest sealed segments via `SET HISTORY POLICY`, never compaction.
   - **StateStore** = durable RF3 queryable key-value state (manual or Feed-sourced), with simple primary keys and up to 10 scalar secondary keys (`KEYS`).
   - **Secondary Index** = persisted replicated query index (`EQ` / `PREFIX` / `RANGE`) over a Feed's records.
3. **Consumption**:
   - **Reader** = independent single-Feed durable cursor (`FROM <feed>` only).
   - **Subscription** = shared durable RF3 progress across cooperating workers (`FROM <feed>` or `FROM DOMAIN <domain>`), with built-in `DELIVERY DELAY` and `MAX DELIVERY ATTEMPTS <n> THEN QUARANTINE|SKIP`.
4. **Stream Processing**:
   - **Pipe** = server-driven exactly-once pipeline reading an in-Domain Subscription and writing to a Feed or StateStore (endpoints may cross Domains). Three modes: **Forward**, **Enrich**, and **Rolling Window**.
5. **Security & Secrets**:
   - Never put plaintext API secrets in WCL. `ISSUE API KEY` takes only the 64-hex BLAKE3-256 `DIGEST`; `CREATE RIVERBED LINK` takes only `WITH KEY ENV <VAR_NAME>`.
6. **Execution**:
   - Statements end with `;`. `--` starts a line comment outside single quotes `'...'`. Escape single quotes inside strings by doubling them (`''`).
   - Scripts commit **one statement at a time** (not a single multi-statement transaction). Order declarations strictly by dependency (see Section 3).

---

## 2. Complete WCL Grammar Reference

### Lexical Tokens
- `<name>`: lowercase dotted identifier (`orders`, `orders.events`, `crm.customers`)
- `<node>`: storage node ID (`node-1`, `store-4`)
- `<dur>`: `<positive-int><ms|s|m|h|d|w>` (e.g. `500ms`, `30s`, `5m`, `2h`, `7d`, `1w`)
- `<size>`: `<positive-int>[B|KB|KiB|MB|MiB|GB|GiB|TB|TiB]` (e.g. `65536`, `256KiB`, `50GiB`)
- `<spec>`: `KEY` | `METADATA '<name>'` | `JSON '<dot.path>'`
- `<start>`: `BEGINNING` | `NOW` | `TIMESTAMP <signed-epoch-ns>` | `CURSOR '<token>'`
- `<kind>`: `DOMAIN` | `SPACE` | `FEED` | `STATESTORE` | `STATE-STORE` | `INDEX` | `WRITER` | `READER` | `SUBSCRIPTION` | `PIPE` | `ROLE` | `LINK` | `DISTRIBUTARY`
- `<action>`: `READ` | `WRITE` | `MANAGE`
- `<format>`: `JSON` | `JSONSCHEMA` | `AVRO` | `PROTOBUF` | `TEXT` | `BYTES` | `CUSTOM <name>`

### All Valid WCL Statements

```text
-- Domains & Feeds
CREATE DOMAIN <domain>;                                   -- alias: CREATE SPACE <domain>;
CREATE FEED <feed> [ENCRYPTED];
ERASE FEED <feed>;                                        -- cryptographic erasure (refuses under Legal Hold)

-- History Policy (Retention & Tiering)
SET HISTORY POLICY ON DOMAIN|FEED <target>
    (TIER AFTER <dur> | EXPIRE AFTER <dur> | MAX RETAINED BYTES <size>)+;
DROP HISTORY POLICY ON DOMAIN|FEED <target>;

-- Legal Holds
SET LEGAL HOLD ON FEED <feed> [REASON '<text>'];
DROP LEGAL HOLD ON FEED <feed>;

-- Record Schemas
SET SCHEMA ON DOMAIN|FEED <target>
    (KEY <format> [SUBJECT '<s'>] [DEFINITION '<text>'] |
     VALUE <format> [SUBJECT '<s>'] [DEFINITION '<text>'])+;
DROP SCHEMA ON DOMAIN|FEED <target>;

-- StateStores (`CREATE` and `DEFINE`, `STATESTORE` and `STATE-STORE` are interchangeable)
CREATE STATESTORE <store> [FROM FEED <feed>]
    [KEYS <key_name> [= <spec>] [UNIQUE] (, <key_name> [= <spec>] [UNIQUE])*];

-- Secondary Indexes
CREATE [UNIQUE] INDEX <index> ON <feed> FIELDS <spec> (, <spec>)*;
GET INDEX <index>
    (EQ <lit>[, <lit>]* | PREFIX <lit>[, <lit>]* [MATCH '<text>'] | RANGE <lit> TO <lit>)
    [LIMIT <n>] [STRICT] [WAIT <ms>];
REBUILD INDEX <index>;
REBUILD INDEXES IN DOMAIN <domain>;

-- Writers & Sessions
CREATE WRITER <writer> TO <feed>;
OPEN WRITER SESSION <writer>;
ALLOCATE WRITER SEQUENCE <writer> EPOCH <u64>;
REVOKE WRITER SESSION <writer> EPOCH <u64>;

-- Readers & Sessions
CREATE READER <reader> FROM <feed> [START AT <start>];
OPEN READER SESSION <reader> [CAPACITY <1..10000>];
CLOSE READER SESSION <reader> EPOCH <u64>;
SEEK READER <reader> TO <start>;

-- Subscriptions
CREATE SUBSCRIPTION <sub> FROM (<feed> | DOMAIN <domain>)
    [START AT <start>]
    [DELIVERY DELAY <dur>]
    [MAX DELIVERY ATTEMPTS <positive-int> [THEN QUARANTINE | THEN SKIP]];
SEEK SUBSCRIPTION <sub> TO <start>;

-- Managed Pipes (Forward / Enrich / Rolling Window)
CREATE PIPE <pipe> FROM SUBSCRIPTION <sub> TO FEED <out_feed>;

CREATE PIPE <pipe> FROM SUBSCRIPTION <sub> TO FEED <out_feed>
    ENRICH STATESTORE <store> [STRICT] [NAMED '<key>']
    BY <spec> [MISS DROP | MISS QUARANTINE <dlq_feed>];

CREATE PIPE <pipe> FROM SUBSCRIPTION <sub> TO STATESTORE <pane_store>
    WINDOW <dur> [EVENT | INGEST]
    [MAX_LATE <dur> | WATERMARK <dur> [GRACE <dur>]]
    [EXPIRE <dur>]
    [LIMIT KEYS <1..512>] [LIMIT BYTES <1..256KiB>]
    BY <spec> (COUNT | SUM <spec> | AVG <spec>)
    [EMIT TO FEED <out_feed>];

PAUSE PIPE <pipe>;
RESUME PIPE <pipe>;
MOVE PIPE COMPUTE [LEASE] <pipe> TO NODE <node>;

-- Cross-Riverbed Distributaries
CREATE RIVERBED LINK <link> AT '<url1,url2,...>' WITH KEY ENV <ENV_VAR>;
CREATE DISTRIBUTARY <dist> FROM LINK <link> (FEED | STATE-STORE) <remote> INTO <local>;
MOVE DISTRIBUTARY LEASE <dist> TO NODE <node>;

-- RBAC, API Keys & Audit
CREATE ROLE <role>;
GRANT <action>[, <action>]* ON NAMESPACE <pattern> TO ROLE <role>;
DENY  <action>[, <action>]* ON NAMESPACE <pattern> TO ROLE <role>;
REVOKE [DENY] <action>[, <action>]* ON NAMESPACE <pattern> FROM ROLE <role>;
EXPLAIN ACCESS FOR ROLE <role> ACTION <action> ON FEED <feed>;
ISSUE API KEY <key_name> ROLE <role> DIGEST <64-hex-blake3> [EXPIRES AT <unix-ns>];
REVOKE API KEY <key_name>;

-- Inspection, Lifecycle & Cluster Nodes
SHOW DOMAINS|SPACES|FEEDS|STATESTORES|STATE-STORES|INDEXES|WRITERS|READERS|SUBSCRIPTIONS
    |PIPES|LINKS|DISTRIBUTARIES|ROLES|GRANTS|API KEYS|HISTORY POLICIES|LEGAL HOLDS
    |SCHEMAS|STORAGE NODES|COMPATIBILITY;
SHOW AUDIT EVENTS [LIMIT <n>];
DESCRIBE <kind> <name>;
RENAME <kind> <old_name> TO <new_name>;
DROP <kind> <name>;
INSPECT PLACEMENT FOR FEED <feed>;
REGISTER STORAGE NODE <node> AT <url> [WITH CAPABILITIES <c1,c2>] [WITH CERT PIN '<p1|p2>'];
REPORT STORAGE NODE <node> CAPACITY <field>=<val>[, <field>=<val>]*;
DRAIN STORAGE NODE <node>;
INSPECT DRAIN FOR STORAGE NODE <node>;
UNDRAIN STORAGE NODE <node>;
RETIRE STORAGE NODE <node>;
```

---

## 3. Strict Dependency Order for Multi-Statement Scripts

Because WCL scripts execute statement-by-statement, always emit declarations in this exact topological order:

1. **Domains**: `CREATE DOMAIN <d>;`
2. **Feeds**: `CREATE FEED <d>.<f> [ENCRYPTED];`
3. **Policies, Holds & Schemas**: `SET HISTORY POLICY ...`, `SET LEGAL HOLD ...`, `SET SCHEMA ...`
4. **StateStores & Secondary Indexes**: `CREATE STATESTORE ...`, `CREATE [UNIQUE] INDEX ...`
5. **Writers, Readers & Subscriptions**: `CREATE WRITER ...`, `CREATE READER ...`, `CREATE SUBSCRIPTION ...`
6. **Managed Pipes & Distributaries**: `CREATE PIPE ...`, `CREATE RIVERBED LINK ...`, `CREATE DISTRIBUTARY ...`
7. **Security**: `CREATE ROLE ...`, `GRANT ...`, `DENY ...`, `ISSUE API KEY ...`, `EXPLAIN ACCESS ...`

When tearing down (`DROP`), run strictly in **reverse order** (Pipes/Distributaries $\to$ Subscriptions/Readers/Writers $\to$ Indexes/StateStores $\to$ Legal Holds $\to$ Feeds $\to$ Domains).

---

## 4. Architecture Decision Tree (Pick the Right Construct)

| Requirement | Use This in WCL |
|---|---|
| Immutable event stream with automatic expiry after 1 week | `CREATE FEED d.f;` + `SET HISTORY POLICY ON FEED d.f EXPIRE AFTER 1w;` |
| Cap per-range disk usage automatically | `SET HISTORY POLICY ON FEED d.f MAX RETAINED BYTES 50GiB;` |
| GDPR / right-to-be-forgotten hard purge | `CREATE FEED d.pii ENCRYPTED;` then later `ERASE FEED d.pii;` |
| Freeze all deletion during audit / litigation | `SET LEGAL HOLD ON FEED d.f REASON '...';` |
| Mutable key-value lookup table (e.g. customers, products) | Manual `CREATE STATESTORE d.customers KEYS email UNIQUE, region;` |
| Materialized latest-value view of a Feed | Feed-sourced `CREATE STATESTORE d.latest FROM FEED d.events KEYS ...;` |
| Point/prefix/range search over historical Feed records | `CREATE INDEX d.by_x ON d.events FIELDS JSON 'x';` + `GET INDEX ...` |
| Single independent consumer (audit, analytics, replay) | `CREATE READER d.audit FROM d.events;` |
| Horizontally scalable worker pool with retry & DLQ | `CREATE SUBSCRIPTION d.workers FROM d.events MAX DELIVERY ATTEMPTS 5 THEN QUARANTINE;` |
| Consume all current and future Feeds in a Domain | `CREATE SUBSCRIPTION d.all FROM DOMAIN d START AT BEGINNING;` |
| Join events with a StateStore (any Domain, zero co-partitioning) | Enrich `CREATE PIPE ... TO FEED ... ENRICH STATESTORE ... BY ...;` |
| Per-key trailing 1h / 5m count, sum, or average | Rolling-Window `CREATE PIPE ... TO STATESTORE ... WINDOW ... EMIT TO FEED ...;` |
| Active-passive or DR cross-cluster replication | `CREATE RIVERBED LINK ...` + `CREATE DISTRIBUTARY ...;` |

---

## 5. Top 15 AI Mistakes & Exact Fixes

1. **Using SQL/Kafka verbs (`DELETE`, `ALTER`, `LIST`, `SELECT`, `CREATE TOPIC`)**
   - **Fix**: Use `DROP`, `SET` / `RENAME`, `SHOW`, `GET INDEX`, `CREATE FEED`.
2. **Putting underscores or hyphens in dotted resource names (`orders.order_events` or `orders.order-events`)**
   - **Fix**: Dotted names allow **only** lowercase ASCII letters, digits, and dots (`^[a-z][a-z0-9]*(\.[a-z][a-z0-9]*)*$`), e.g. `orders.events` or `orders.orderevents`. *(Only Storage Node IDs allow hyphens like `store-4`; named StateStore keys like `customer_id` are not dotted resource names.)*
3. **Forgetting `KEYS key, pane` on a Window Pipe's target StateStore**
   - **Fix**: Every Window Pipe target StateStore **must** declare non-unique named keys `key` and `pane`: `CREATE STATESTORE orders.panes KEYS key, pane;`.
4. **Combining `MAX_LATE` and `WATERMARK` in the same Window Pipe**
   - **Fix**: Pick **one** lateness model — either `MAX_LATE <dur>` OR `WATERMARK <dur> [GRACE <dur>]`. Both require the `EVENT` clock (never `INGEST`).
5. **Declaring `EMIT TO FEED` without `MAX_LATE` or `WATERMARK`**
   - **Fix**: Panes can only provably close with a lateness bound. Always include `MAX_LATE` or `WATERMARK` when using `EMIT TO FEED`.
6. **Setting `EXPIRE` $\le$ `MAX_LATE` or `GRACE` on a Window Pipe**
   - **Fix**: `EXPIRE` must be **strictly greater** than `MAX_LATE` or `GRACE` so closed panes and revision markers survive past the lateness window.
7. **Using `WINDOW ... LIMIT BYTES` above `256KiB` or `LIMIT KEYS` above `512`**
   - **Fix**: Server enforces `LIMIT KEYS` in `1..=512` and `LIMIT BYTES` in `1..=262144` (`256KiB`).
8. **Putting `FROM DOMAIN` on `CREATE READER`**
   - **Fix**: Readers only read one exact Feed. Use `CREATE SUBSCRIPTION <s> FROM DOMAIN <d>;` for Domain-wide consumption.
9. **Assuming `CREATE PIPE` endpoints must be in the same Domain**
   - **Fix**: Only the Pipe's own name and its input `SUBSCRIPTION` must share the same Domain. Output Feeds, lookup StateStores, quarantine Feeds, and emit Feeds may be in **any** Domain.
10. **Putting `= <extractor>` on a Manual StateStore's `KEYS`**
    - **Fix**: Manual stores omit extractors (`KEYS email UNIQUE, region`). Feed-sourced stores (`FROM FEED ...`) declare extractors (`KEYS email = JSON 'email' UNIQUE`).
11. **Writing `EXPIRE AFTER 7` without a time unit**
    - **Fix**: Durations always require a unit: `ms`, `s`, `m`, `h`, `d`, or `w` (e.g. `7d`, `1w`). Zero durations refuse.
12. **Using `MIN` or `MAX` in `GET INDEX ... RANGE`**
    - **Fix**: WCL `GET INDEX RANGE <lo> TO <hi>` requires concrete closed bounds on both sides. Use the typed SDK/HTTP Index query API for open bounds.
13. **Putting a plaintext API secret in `ISSUE API KEY`**
    - **Fix**: Compute the 64-character lowercase hex BLAKE3-256 hash off-box and pass only `DIGEST <64-hex>`.
14. **Trying to `DROP FEED` or `ERASE FEED` while a Legal Hold is active**
    - **Fix**: Check `SHOW LEGAL HOLDS;` and run `DROP LEGAL HOLD ON FEED <feed>;` first (only when legally authorized).
15. **Expecting `EXPIRE AFTER 1w` to delete individual records at the exact 7-day millisecond**
    - **Fix**: Retention deletes **sealed segments** as a contiguous prefix once each segment's newest record's `ingest_time_ns` passes `expire_after_ns`. Data may live slightly past `1w` until its segment seals and the next sweep tick runs.

---

## 6. Copy-Paste Production Patterns (All Parser-Validated)

### Pattern A: Domain + Feed + 1-Week / 50GiB Retention + Schema

```sql
CREATE DOMAIN billing;
CREATE FEED billing.invoices;
SET HISTORY POLICY ON DOMAIN billing TIER AFTER 1h EXPIRE AFTER 1w;
SET HISTORY POLICY ON FEED billing.invoices EXPIRE AFTER 30d MAX RETAINED BYTES 50GiB;
SET SCHEMA ON FEED billing.invoices KEY TEXT VALUE JSON SUBJECT 'billing-invoice-v1';
```

### Pattern B: Manual + Feed-Sourced StateStores & Secondary Index

```sql
CREATE DOMAIN crm;
CREATE FEED crm.events;
CREATE STATESTORE crm.customers KEYS email UNIQUE, tier;
CREATE STATESTORE crm.latest FROM FEED crm.events
  KEYS customer = JSON 'customer.id', region = METADATA 'region';
CREATE INDEX crm.byemail ON crm.events FIELDS JSON 'email';
GET INDEX crm.byemail EQ 'alice@acme.com' LIMIT 10 STRICT WAIT 1000;
```

### Pattern C: Cross-Domain Enrichment Pipe with Quarantine DLQ

```sql
CREATE DOMAIN orders;
CREATE FEED orders.placed;
CREATE FEED orders.enriched;
CREATE FEED orders.dlq;
CREATE SUBSCRIPTION orders.enrichsub FROM orders.placed
  START AT BEGINNING
  DELIVERY DELAY 2s
  MAX DELIVERY ATTEMPTS 5 THEN QUARANTINE;
CREATE PIPE orders.enricher
  FROM SUBSCRIPTION orders.enrichsub
  TO FEED orders.enriched
  ENRICH STATESTORE crm.customers STRICT NAMED 'email'
  BY JSON 'customer_email'
  MISS QUARANTINE orders.dlq;
```

### Pattern D: Rolling Event-Time Window Pipe with Watermark, Grace, Bounds & Emit

```sql
CREATE DOMAIN metrics;
CREATE FEED metrics.payments;
CREATE FEED metrics.hourlyspend;
CREATE STATESTORE metrics.panes KEYS key, pane;
CREATE SUBSCRIPTION metrics.windowsub FROM metrics.payments START AT BEGINNING;
CREATE PIPE metrics.hourly
  FROM SUBSCRIPTION metrics.windowsub
  TO STATESTORE metrics.panes
  WINDOW 1h EVENT
  WATERMARK 5m GRACE 30s
  EXPIRE 2h
  LIMIT KEYS 256 LIMIT BYTES 128KiB
  BY JSON 'customer_id' SUM JSON 'amount_cents'
  EMIT TO FEED metrics.hourlyspend;
```

### Pattern E: Least-Privilege RBAC & API Key Issuance

```sql
CREATE ROLE orders.checkout;
GRANT WRITE ON NAMESPACE orders.placed TO ROLE orders.checkout;
GRANT READ ON NAMESPACE crm.customers TO ROLE orders.checkout;
DENY MANAGE ON NAMESPACE orders.* TO ROLE orders.checkout;
EXPLAIN ACCESS FOR ROLE orders.checkout ACTION WRITE ON FEED orders.placed;
ISSUE API KEY orders.checkoutkey
  ROLE orders.checkout
  DIGEST 0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef;
```

### Pattern F: Safe Node Maintenance & Cross-Riverbed DR

```sql
-- Drain a node safely before maintenance or scale-in
DRAIN STORAGE NODE store-4;
INSPECT DRAIN FOR STORAGE NODE store-4;
-- Once safe_to_remove is true:
RETIRE STORAGE NODE store-4;

-- Replicate a Feed to a disaster-recovery Riverbed
CREATE RIVERBED LINK dr
  AT 'https://dr-1.internal:7071,https://dr-2.internal:7071'
  WITH KEY ENV WHITEWATER_DR_API_KEY;
CREATE DISTRIBUTARY orders.dr
  FROM LINK dr FEED orders.placed INTO orders.placed;
```

---

## 7. AI Self-Verification Workflow

Before presenting or applying generated WCL:

1. **Validate syntax offline** (zero cluster required):
   ```bash
   wwctl validate -f generated.wcl
   ```
2. **Verify naming compliance**: check every Domain, Feed, StateStore, Index, Writer, Reader, Subscription, Pipe, and Role name matches `^[a-z][a-z0-9]*(\.[a-z][a-z0-9]*)*$` (no underscores or hyphens in dotted resource names).
3. **Verify cross-statement preconditions**:
   - Owning Domain declared before its resources.
   - Window Pipe target StateStore has `KEYS key, pane`.
   - `EMIT TO FEED` paired with `MAX_LATE` or `WATERMARK`.
   - `EXPIRE` strictly greater than `MAX_LATE` / `GRACE`.
   - No plaintext secrets in `ISSUE API KEY` or `CREATE RIVERBED LINK`.
4. **Verify after applying**:
   - `DESCRIBE FEED <name>;` (confirm `effective_history_policy`, `effective_schema`, and `legal_hold`)
   - `EXPLAIN ACCESS FOR ROLE <role> ACTION <action> ON FEED <feed>;`
   - `wwctl doctor` (confirm Control Plane leader, healthy nodes, and Operations Advisor status)
