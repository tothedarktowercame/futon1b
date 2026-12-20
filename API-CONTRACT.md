# futon1a substrate HTTP API — route-by-route contract spec

This is the contract `futon1b_server.clj` must implement for the operational
switchover (E-futon1b-operational-switchover in futon2/holes). Extracted from
futon1a source 2026-07-10 at boundary commit `a71c399`. File:line references
are into futon1a at that commit.

Sources: `src/futon1a/http/app.clj` (dispatch), `src/futon1a/api/routes.clj`
(handlers), `src/futon1a/compat/futon1_write.clj` (doc builders / id minting),
`src/futon1a/core/pipeline.clj` (gates), `src/futon1a/api/snapshot.clj`,
`src/futon1a/auth/penholder.clj`, `src/futon1a/ingest/open_world.clj`,
`src/futon1a/model/validation.clj`, `src/futon1a/core/invariants.clj`,
`src/futon1a/core/xtdb.clj`, `src/futon1a/system.clj`.

---

## 0. Transport, encoding, routing mechanics

**Request body parsing** (`app.clj:83-88` `parse-body`):
- If request `Content-Type` contains `application/json` → cheshire
  `json/decode` with **keywordized keys** (`app.clj:73-81`). JSON key
  `"evidence/id"` becomes the namespaced keyword `:evidence/id`, so JSON and
  EDN clients hit the same code paths.
- Otherwise → **EDN** via `edn/read-string` with `*data-readers*`
  (`app.clj:60-71`). Empty/absent body → `{}`. A non-map body is wrapped as
  `{:_body v}`.

**Response serialization** (`app.clj:47-58` `wants-json?`/`response`):
- If the request's `Accept` **or** `Content-Type` header contains
  `application/json` → JSON via cheshire (`{:escape-non-ascii true}`),
  `Content-Type: application/json; charset=utf-8` (`app.clj:40-45`). Note:
  EDN keywords serialize as strings without the leading colon
  (`:pattern/library` → `"pattern/library"`); map keys like `:evidence/id` →
  `"evidence/id"`.
- Otherwise → **EDN** `pr-str`, `Content-Type: application/edn;
  charset=utf-8` (`app.clj:33-38`). EDN is the default and canonical format.
- No transit anywhere.

**Query params**: parsed with `ring.util.codec/form-decode` on the raw query
string (`app.clj:213`) — a map of **string keys → string values**.

**`/api/alpha` aliasing** (`app.clj:109-131`): `alpha-strip` returns the
suffix after `/api/alpha` (`"/api/alpha/types"` → `"/types"`, bare
`/api/alpha` → `"/"`); `api-strip` does the same for `/api` **excluding**
`/api/alpha` (for Arxana's `arxana-store`, which normalizes its base URL to
`/api`). Dispatch is one big `cond` in `ring-handler` (`app.clj:210-1042`);
some routes match the literal full `uri` (all evidence GETs, hyperedge GETs,
census, patterns/activation, POST `/api/alpha/entity`, POST
`/api/alpha/relation`, POST `/api/alpha/evidence`), others match
`alpha-uri`/`api-uri` (hyperedge POST, snapshot, types, entity reads). Net
effect: everything below is reachable under `/api/alpha/...`; `/entity`,
`/relation`, `/hyperedge`, `/relations/batch`, `/snapshot`,
`/snapshot/restore` also work under bare `/api/...`; `/types*`,
`/entity/{id}` (GET) and `/write` also exist at the root. **Match order
matters**: `/api/alpha/evidence/sessions` and `.../chain` are matched before
the generic `/api/alpha/evidence/{id}` prefix.

**Penholder resolution for compat writes** (`app.clj:176-182`
`compat-penholder`): body `:penholder` → `x-penholder` header (trimmed,
non-empty) → server default `:compat/penholder` (env
`FUTON1A_COMPAT_PENHOLDER`, `system.clj:190`). Exceptions: `/write`,
`/ingest`, `/types/parent`, `/types/merge` build the request from the body
only (`base-req`, `app.clj:217-221`) — for those, `:penholder` **must be in
the body**; there is no header fallback.

**Error envelope** (uniform): layered `ex-info`s are mapped by
`errors/error->response` (`errors.clj:8-25`) to
`{:error {:layer <0|1|2|3|4> :reason <kw> :context <map>}}` with status from
the layer: **L4=400** (model/validation, `validation.clj:8-13`), **L3=403**
(penholder, `penholder.clj:9-14`), **L2=500** (integrity,
`invariants.clj:9-14`), **L1=409** (identity, `identity.clj:9-12`),
**L0=503** (durability, `xtdb.clj:14-19`). Unexpected exceptions → `500
{:error {:reason :exception :message ...}}` (`routes.clj:45-49`). Unknown
GET → `404 {:error {:reason :not-found :path :method}}`; other methods →
`405` (`app.clj:90-101`).

---

## 1. The write pipeline (shared by all writes)

Every mutation goes through `pipeline/run-write!` (`pipeline.clj:52-150`) or
`pipeline/run-open-world!` (`pipeline.clj:243-301`), strictly L4→L3→L2→L1→L0:

1. **L4 — model validation (400)**: `expansion/expansion-gate!` (no-op unless
   `:expansion` supplied); `mv/validate-model!` (`validation.clj:15-32`) —
   model must be a map containing every `:required-keys` key; tx-ops must be
   a vector of vectors.
2. **L4 — canonical-id gate** (`pipeline.clj:77-78` →
   `open-world/gate-entity-id!`, `open_world.clj:28-58`): runs only when the
   `:model` map has `:entity/type`. Looks up a registered descriptor for that
   type (`registry/get-model`); if the descriptor carries `:id-pattern`, the
   value of `:id-field` (default `:entity/id`) is classified
   (`open_world.clj:11-26`): matches `:id-pattern` → accept; matches any
   `:queue` regex → write proceeds but is recorded on the gate queue
   (`gate-queue/record!`, visible at `GET /meta/model/queue`,
   `routes.clj:102-107`); otherwise → recorded + **thrown as L4 400
   `:non-canonical-id`**. The `:mission/doc` contract is seeded at boot
   (`system.clj:135`). No descriptor / no `:id-pattern` → no-op.
3. **L3 — authorization (403)**: `auth/authorize!` (`penholder.clj:21-37`) —
   penholder must be a non-blank string **and** a member of
   `allowed-penholders` (env `FUTON1A_ALLOWED_PENHOLDERS`, comma-separated;
   `system.clj:188`). Errors: `:missing-penholder`, `:forbidden`.
4. **L2 — integrity (500)**: `ent/validate-entity` / `ent/validate-relation`
   (`entity.clj:16-29`) when the model carries entity/relation keys (requires
   `:entity/id`+`:entity/type`, or
   `:relation/id`+`:relation/from`+`:relation/to`).
5. **L1 — identity uniqueness (409)**: only when an `:identity` map is
   supplied (none of the routes below use it except `/write` callers that
   pass one).
6. **Type auto-registration**: `types/tx-ops-for-docs`
   (`type_registry.clj:47-65`) prepends idempotent puts of type docs for
   every `:entity/type` / `:relation/type` / `:hx/type` seen in the put docs
   — this is how `/types` gets populated.
7. **Counter-ratchet** (`invariants.clj:115-147`): simulates before/after
   counts of protected classes `:entity :relation :descriptor :docbook` over
   the tx's ids; any decrease throws L2 500 `:counter-ratchet` unless the
   class is in `:allow-drop-classes`. (Hyperedges/evidence are **not**
   protected — deletes pass.)
8. **L0 — durable write (503)**: `xt/durable-write-tx!` (`xtdb.clj:137-153`)
   — submit tx, `tx-sync!`, then `verify-materialized!` (`xtdb.clj:40-66`):
   every put doc must have `:xt/id` and be readable back, else 503
   `:postcommit-missing-entities`. A proof-path is built and appended to the
   proof log; success returns `{:ok? true :tx-id <str> :path/id <str> :path
   <proof-path>}` — handlers surface `:tx-id` and `:path/id`.

There is **no sanitize function** in futon1a. The closest things:
`normalize-type` (string→keyword, strips leading `:`; `app.clj:161-168`,
`routes.clj:747-754`, `futon1_write.clj:11-18`), `normalize-text`
(trim/blank→nil), and JSON output escaping (`:escape-non-ascii`). A
replacement need only replicate the normalizations noted per-route below.

---

## 2. Health

### GET /health (also /healthz)
`app.clj:223-239` → `routes/health` (`routes.clj:60-66`) →
`health/health-report` (`health.clj:22-41`).
- No params. Runs an `:xtdb` check (`xtdb/status node`).
- **200** when all checks ok, **503** when degraded. Body:
  `{:status :ok|:degraded :counts {} :checks {:xtdb {:ok? true :status
  <xtdb-status-map>}} :last-error nil}` (`/healthz` variant's check returns
  just `{:ok? true}`).

---

## 3. Evidence

### POST /api/alpha/evidence
`app.clj:798-806` → `routes/compat-write-evidence` (`routes.clj:761-831`).
- Penholder: `compat-penholder` (body/header/default). Gates: full
  `run-write!` with `:model {}` (so **no** L4 canonical-id gate, no L2 entity
  checks — effectively L3 penholder + L0 durability + counter-ratchet no-op)
  and `:claim {:op :compat/evidence-write}`.
- Body fields (each accepted with or without the `evidence/` namespace,
  namespaced wins):
  - required: `:evidence/type` (normalized to keyword; missing → **400**
    `{:error "evidence/type required"}`), `:evidence/claim-type` (same,
    `"evidence/claim-type required"`), `:evidence/author`
    (`"evidence/author required"`). These three 400s are plain
    `{:error <string>}`, not the layered envelope.
  - optional: `:evidence/id` (default: random UUID string), `:evidence/at`
    (default: `Instant/now` ISO string), `:evidence/body` (default `{}`),
    `:evidence/subject` (map, conventionally `{:ref/type kw :ref/id str}`),
    `:evidence/tags` (stored as `(vec …)`, default `[]`),
    `:evidence/pattern-id`, `:evidence/session-id`, `:evidence/in-reply-to`,
    `:evidence/fork-of`, `:evidence/conjecture?` (coerced `boolean`),
    `:evidence/ephemeral?` (coerced `boolean`) — the last two only stored
    when present (`routes.clj:813-816`).
- **Ephemeral handling**: `:evidence/ephemeral? true` is *stored as a flag
  only*. Nothing in the read paths filters on it; there is no TTL/skip logic
  anywhere in futon1a. (futon3c's backend-side `filter-and-sort-entries`
  excludes ephemeral by default — that filtering lives client-side of this
  API today.)
- Duplicate-id guard: if the id already exists → **409** `{:error "duplicate
  evidence id" :evidence/id <id>}` (`routes.clj:791-792`). Evidence is
  append-only, not upsert.
- Success: **201** `{:ok true :evidence/id <id> :entry
  <stored-doc-minus-:xt/id> :tx-id <str> :path/id <str>}`
  (`routes.clj:826-831`). Doc is stored with `:xt/id` = `:evidence/id`.

### GET /api/alpha/evidence/{id}
`app.clj:1029-1036`. Direct entity lookup (id = raw URI suffix, **not**
URL-decoded here).
- **200** with the doc minus `:xt/id` (top-level evidence map, no envelope)
  when found and it has `:evidence/id`; else **404** `{:error "not found"
  :evidence/id <id>}`.

### GET /api/alpha/evidence/{id}/chain
`app.clj:1011-1027`. Follows `:evidence/in-reply-to` links (cycle-safe) from
`{id}` back to the root. Always **200** `{:chain [<root> ... <id-entry>]}`
(oldest first; empty chain if id unknown).

### GET /api/alpha/evidence?…
`app.clj:808-867` (inline in app.clj). Query params (**exact HTTP strings**):
- `type` — evidence type; normalized to keyword, exact match on
  `:evidence/type`.
- `claim-type` — keyword match on `:evidence/claim-type`.
- `subject-type`, `subject-id` — post-filter on
  `[:evidence/subject :ref/type]` (keyword) / `[:evidence/subject :ref/id]`
  (string).
- `session-id` — exact match on `:evidence/session-id`.
- `author` — exact match on `:evidence/author`.
- `since` — post-filter: `(compare (str (:evidence/at e)) since) >= 0`, i.e.
  lexicographic ISO-8601 string comparison, **inclusive**.
- `tags` — comma-separated list, **AND** semantics; each requested tag string
  must equal the `name` of some stored tag (tolerant of stored
  keyword/symbol/string) (`app.clj:852-861`).
- `limit` — int; applied after sort; unparseable → ignored (unbounded).
- Sort: newest first by `:evidence/at`.
- **200** `{:entries [<doc minus :xt/id> ...] :count <returned-count>}`.
- **NOT supported by futon1a today**: `before`, `tag` (singular),
  `include-ephemeral` — silently ignored if sent. futon1b SHOULD add
  `before` + `include-ephemeral` (the futon3c EvidenceBackend protocol grew
  them 2026-07-10) — flagged as a deliberate contract extension.

#### Futon1b temporal evidence extension (P6, 2026-09-27)

`GET /api/alpha/evidence` and `/api/alpha/evidence/count` accept:

- `system-as-of=T`: select evidence as known to XTDB at system time T.
- `valid-as-of=T`: select evidence valid at XTDB valid time T.
- Both may be supplied; each constrains its own axis. An omitted axis keeps
  XTDB's current-time default. With neither, existing behaviour is unchanged.
- Values must be ISO-8601 instants with a UTC offset (e.g.
  `2026-09-24T17:00:00Z`). Invalid or empty values return **400**, with
  `:error :reason :invalid-temporal-instant` and `:context` naming the
  parameter, value and an explanatory message. They are never ignored.

The public evidence writer calls `put-doc-with-rescue!` without `valid-from`,
so XTDB valid time starts at insertion/system time. `:evidence/at` is a
separate caller-supplied event timestamp: backdating it does **not** backdate
XTDB validity. `since`/`before` still compare that event-time string; they do
not substitute for either as-of parameter. Data inserted with explicit
valid-from through other XTDB ingestion paths is read on its actual valid axis.

Selection, pagination and full-body hydration use the same supplied temporal
basis. Retain both as-of parameters when following `next-cursor`. Temporal tag
queries use the authoritative XTDB scan because the tag sidecar stores only
current membership; current queries continue using the sidecar. Existing page,
scan and deadline bounds still apply. These parameters are supported on the
list and count routes only; point, chain, sessions and text-search reads are
not temporal APIs.

#### Futon1b bounded-page extension (2026-07-22)

Futon1b deliberately does not preserve futon1a's unsafe unbounded realization
for this route. Every response is one newest-first keyset page over a compact
projection; full bodies are hydrated only after the exact window is selected.

- `limit` defaults to 100 and must be an integer from 1 through 1000. Invalid,
  non-positive, and oversized values return **400**.
- A full page carries `:next-cursor {:at <iso-string> :id <xt-id>}`. Continue
  with `cursor-at` and `cursor-id`. An absent cursor means the exact filtered
  result is exhausted. A cursor may lead to one final empty page when the
  preceding page ended exactly at EOF.
- Futon3c's `Futon1bBackend` follows these cursors when protocol semantics
  require more than one page; it never asks the store JVM for an unbounded
  response.
- Corpus-wide read routes share two admission permits. A contending scan gets
  **503** `{:error :expensive-read-busy :retry-after-seconds 1}` while write,
  point-read, and `/health` workers remain available.
- **Scan bound (2026-08-23, E-futon1b-gc-wedge).** Post-filtered reads
  (`tags`, `subject-type`, `subject-id`, `pattern-id`, `include-ephemeral=false`)
  scan at most 20,000 projected rows per request. Every response carries
  `:scanned <n>`. If the ceiling stopped the scan before `limit` matches were
  found, the response carries `:incomplete true`, `:scan/max 20000` and a
  `:next-cursor` — **fewer entries than `limit` is then NOT end-of-corpus**;
  continue from the cursor. Callers that treated a short page as exhaustion
  must check `:incomplete`.
- **Deadline.** Every store read runs under a 60 s JDBC deadline. Expiry is
  **504** `{:error :query-deadline-exceeded :timeout-s 60 :retry-after-seconds 5}`
  and releases the admission permit.
- `/api/alpha/hyperedges` `limit` is capped at 1000 (**400** above it);
  advance `after` to page.
- Cheap `/health` reports `:permits/available`, `:permits/waiters`, `:holders`
  (id, sanitized shape, trace-id, thread, age-ms), `:oldest-holder-ms`,
  `:stats` (admitted/rejected/timed-out/errored/completed), `:heap`,
  `:metaspace-used-mb` and `:gc` without taking a permit.
- Current `/api/alpha/memory/projection` reads use the synchronously maintained
  in-memory index and do not consume or contend for a corpus-scan permit.
  Explicit bitemporal projection still uses the expensive-read admission gate.
- The HTTP executor admits at most four running requests plus sixteen queued
  exchanges. This bounds abandoned client connections in heap. Endpoint
  hyperedge searches apply membership and limit inside XTDB before full-body
  hydration; `limit` is not a post-realization truncation.

### GET /api/alpha/evidence/text-search

Futon1b extension backed by the derived FTS5 sidecar. FTS5 selects candidates;
the current XTDB evidence projection remains authoritative. Re-checks run in
waves of the requested `limit`, with at most four XTDB queries in flight inside
the process-wide four-query budget. A later wave is read only when the current
wave does not contain enough surviving documents.

**Callers MUST check the HTTP status and `:ok` before interpreting results.**
Every successful mode returns HTTP **200** with `:ok true`, including a search
whose `:results` is genuinely empty. Admission rejection returns HTTP **503**,
the `Retry-After` header, and
`{:ok false :error :expensive-read-busy :retry-after-seconds 1}`. It is not an
empty search result and must be retried with backoff. In particular, piping the
body through a row counter without first making non-2xx status fatal is not a
valid client of this endpoint.

The `:ok true` success marker is an additive response-shape change made on
2026-08-21. Existing result keys and values are unchanged.

- `q` is tokenized and quoted before being passed to FTS5. `AND` and `OR` are
  the only accepted operators.
- `author`, `session-id`, `since`, `before`, and `include-ephemeral` retain the
  evidence-route filtering semantics.
- `limit` is the returned-result bound.
- `offset` skips that many rows in the ranked FTS5 candidate window. It
  defaults to zero and is capped at **10000**; invalid values return **400**.
- `hydrate` defaults to `true`, preserving the existing response:
  `{:ok true :results [{:score <bm25> :entry <full evidence doc>} ...] ...}`.
  `hydrate=false` performs the same candidate selection and XTDB re-check but
  returns only `:score`, `:evidence/id`, `:evidence/at`, `:evidence/author`,
  and `:evidence/type`. For the same request its ids and order are identical to
  hydrated mode.
- `df=t1,t2,...` selects an index-only mode and does not read XTDB. Each term
  is sanitized by the same quoting function as `q`. At most **32** terms are
  accepted. Response:
  `{:df {"t1" <document-frequency> ...} :indexed <indexed-row-count>}`.
- `stats=true` returns sidecar statistics:
  `{:indexed <n from the last catch-up> :errors <live-index failures since
  boot> :last-error {:id :at :error} :last-at <catch-up checkpoint>
  :rows <indexed rows> :ready <bool> :periodic? <bool>
  :catch-up-running? <bool>}`.
  - `:last-at` is the **catch-up checkpoint**, not a freshness watermark —
    live appends index without advancing it, so the index is routinely
    newer than `:last-at`. Do not read a stale `:last-at` as a stalled index.
  - `:errors` counts fire-and-forget `on-append!` failures. Each one also
    logs `[fts] index failed id=… at=… — <reason>` and lands in
    `:last-error`, so a gap is attributable rather than merely counted.
  - `:periodic?` reports the repair loop (below). `:catch-up-running?` is
    true while a build holds the single-flight guard.
- **Repair loop.** A catch-up runs every `FUTON1B_FTS_CATCHUP_MS` ms
  (default 300000; `<= 0` disables) so a failed live index is repaired
  without a restart. It uses a smaller page than the boot build, because
  the batch write transaction is what contends with `on-append!` for
  sqlite's single writer. `catch-up!` is single-flight: a concurrent
  caller (periodic loop vs. a manual `POST {:op :catch-up}`) receives
  `{:skipped :already-running}` rather than starting a second scan.

### GET /api/alpha/evidence/count
**Does not exist in futon1a** (falls through to the `{id}` handler → 404).
futon1b SHOULD add it (protocol `-count`, `{:count <n>}`, same query params
as the evidence query minus `limit`) — deliberate contract extension.

### GET /api/alpha/evidence/sessions
`app.clj:886-947`. Params: `since` (inclusive, restricts *entries*
considered — a session whose latest entry is older simply disappears),
`author` (exact match), `limit` (int, caps session count).
- **200**:
```clojure
{:window-since <since-or-nil>
 :author-filter <author-or-nil>
 :total-sessions <n>
 :total-entries <n>          ; entries after since/author filtering
 :sessions [{:session-id s :count n
             :types [<str> ...]     ; distinct, sorted, (str kw) e.g. ":claim"
             :authors [<str> ...]
             :first-at <iso-str> :latest-at <iso-str>} ...]}
```
- Sessions sorted newest `:latest-at` first. Note `:types`/`:authors` values
  are `(str kw)` so keywords appear **with** the leading colon here (unlike
  the entry stream).

---

## 4. Hyperedges

### POST /api/alpha/hyperedge (alias POST /api/hyperedge)
`app.clj:344-365` → `routes/compat-upsert-hyperedge` (`routes.clj:1056-1128`)
using `f1w/upsert-hyperedge-doc` (`futon1_write.clj:230-287`).
- Penholder: `compat-penholder`. Gates: `run-write!` with `:model {}` → L3
  penholder + counter-ratchet (hyperedges unprotected) + L0
  verify-materialized; `:claim {:op :compat/futon1-hyperedge}`.
- Body:
  - `:hx/type` (or `:type`) — **required**, string or keyword, normalized to
    keyword. Missing → thrown ex-info without `:error` layer map → **500**
    `{:error {:reason :exception :message "hx/type required"}}` (not 400 — a
    replacement may preserve this wart or fix it).
  - `:hx/endpoints` (or `:endpoints`) — **required non-empty sequence**. Each
    endpoint: a string entity-id, or a rich map — `normalize-endpoint`
    (`futon1_write.clj:185-222`) resolves `:entity-id`/`:id`/`:name` (name →
    entity lookup)/`:article`/`:entity {…}`, plus optional `:role` (keyword)
    and `:passage` (string). Unresolvable endpoint → 500 "unresolvable
    endpoint".
  - optional: `:props` or `:hx/props` (map — stored verbatim under
    `:hx/props`, keys exactly as sent, no normalization),
    `:hx/content`/`:content` (map), `:hx/labels`/`:labels` (normalized to
    keywords), `:hx/confidence` (number), `:hx/id`/`:id` (overrides minted
    id).
  - `:hx/valid-time` (or `:valid-time`) — optional; epoch-millis number,
    numeric string, or ISO-8601 instant. The futon1b compatibility server
    parses this strictly: an unparseable value is rejected rather than
    silently becoming a current-time write. The instant is submitted as
    XTDB2 `:valid-from` metadata for both puts and retractions and is
    **never stored in the document**.
  - `:hx/op` (or `:op`) `"retract"` — delete instead of put
    (`routes.clj:1091, 1102-1104`).
- **Id minting — stable**: unless `:hx/id` supplied, `hx-id = "hx:" +
  <type-sans-colon> + ":" + (str/join "." (sort endpoint-ids))`
  (`stable-hyperedge-id`, `futon1_write.clj:224-228`). Sorted endpoints ⇒
  same type+endpoint-set always maps to the same id (idempotent upsert).
  Plain readable string, not a digest.
- Stored doc: `{:xt/id hx-id :hx/id hx-id :hx/type kw :hx/endpoints
  [<entity-id-str> ...] :hx/ends [{:entity-id .. :role? :passage?} ...]}`
  plus `:hx/props` / `:hx/content` / `:hx/labels` / `:hx/confidence` when
  present (`futon1_write.clj:269-277`).
- **No-op write guard** (`routes.clj:1096-1101`, 2026-07-10): for a **plain
  put only** (not retract, no explicit valid-time), if the freshly built doc
  equals the currently stored doc, the pipeline is skipped (no tx, no proof
  path) and the response is **200** `{:profile "default" :hyperedge
  <public-shape> :no-op? true}` — **no `:tx-id`/`:path/id`**.
- Normal success: **200** `{:profile <x-profile-header-or-"default">
  :hyperedge {:hx/id .. :hx/type .. :hx/endpoints .. :hx/ends .. (+opt keys)}
  :tx-id .. :path/id ..}`; retract adds `:retracted? true`.

### GET /api/alpha/hyperedge/{id}
`app.clj:380-384` → `routes/hyperedge-by-id` (`routes.clj:1130-1139`). The
whole URI tail after `/api/alpha/hyperedge/` is URL-decoded and used as the
id — ids like `hx:code/v05/contains:a.b` (containing `:` and `/`) work
because the tail is taken wholesale.
- **200**: the hyperedge doc minus `:xt/id` (top-level map, no envelope),
  only if the doc exists **and** has `:hx/id`; otherwise **404** `{:error
  "not found" :hx/id <id>}`.

### Minted act IDs (P6b, opt-in on POST /api/alpha/hyperedge)

`:hx/mint-id true` allocates a fresh opaque `act:<random-uuid>` ID at write
time and returns `{:ok true :hx/id ... :minted? true}`. Two identical acts
remain distinct. Absent or false preserves the existing derived/explicit-ID
semantics. The option must be boolean; minting cannot also specify `:hx/id`
(or `:id`) or request retraction. The pure document builder and compound
memory/assert writer reject minting options: use the hyperedge write route.

Optional `:hx/idempotency-key` must be a nonblank string with minting enabled.
Keys are global within the store: callers should namespace delivery keys.
The act and a receipt in `:hyperedge-act-keys` commit in one XTDB transaction;
receipt read/check/write is serialized on the existing owning node object.
No process-local key registry is authoritative. Same key and normalized
request (including explicit valid time) returns the original ID with
`:no-op? true`, without another transaction. Reusing a key for a different
request returns **409** `:idempotency-conflict`. A new key mints a new act.
Validation failures are **400**. A failed transaction or failed read-back is
an error, never a successful mint; act and receipt are not rescued separately.

To retract, send the returned `:hx/id` with the original type/endpoints and
`:hx/op "retract"`, omitting minting/idempotency options. Existing
`:hx/valid-time` and valid/system as-of reads apply independently to each act.
Receipts survive retraction, so retrying the original keyed write acknowledges
its original ID without resurrecting it. New acts require a new delivery key.

### GET /api/alpha/hyperedges?type=…&end=…&limit=…&as-of=…
`app.clj:387-403`. Requires `type` **or** `end`, else **400** `{:error "type
or end parameter required"}`. `limit` = int (unparseable ignored). When both
`end` and `type` are present they are conjunctive: endpoint membership is
matched first with the type predicate pushed into the same bounded query.
Extra params for type-only queries: `repo`, `source-file`. Both type and end
queries additionally accept `fields`, a comma-separated list of document paths
such as `hx/id,hx/type,hx/endpoints,hx/props.pattern/ref`. When present, each
returned hyperedge contains only the requested paths. A path absent from a
particular sparse document is omitted; this is not a 400 because heterogeneous
hyperedges legitimately do not share every property.

For bounded type queries, `fields` drives the ordered window projection.
`hx/id`, `hx/type`, `hx/endpoints`, `prop/timestamp`, `prop/repo`,
`prop/source-file`, and any nested `hx/props.<path>` resolve directly to storage
columns and skip full-document hydration entirely. Mixed requests skip
hydration when every path resolves this way; an unknown top-level path still
uses the full document and is omitted when absent. Omitting `fields` preserves
both the existing narrow window columns and full-document response
byte-for-byte.

The futon1b compatibility server additionally accepts `as-of` (alias
`valid-as-of`) and `system-as-of`, each as a strict ISO-8601 instant.
They set the XTDB2 valid-time and system-time bases for both the bounded id
query and subsequent document hydration. Omitting them returns the current
projection. A malformed temporal parameter is rejected rather than ignored.
- **type branch** → `routes/hyperedges-by-type` (`routes.clj:1150-1189`):
  index-only id lookup on `:hx/type` (15s query timeout), ids sorted by
  `str`, docs pulled lazily; `repo`/`source-file` filter against `:hx/props`
  under **both** keyword and string keys (`:repo`/`"repo"`)
  (`routes.clj:1171-1174`). Response **200** `{:hyperedges [<doc minus
  :xt/id> ...] :count <n> :count-exact? <boolean>}`. By default, `:count` is
  the returned-documents count and the bounded response is cache-eligible.
  `include-total=true` explicitly opts into the **true total** for an
  unfiltered type (even if `limit` truncated `:hyperedges`) and reports
  `:count-exact? true`; repo/source-file-filtered requests still report the
  returned-documents count. If exact totals acquire a consumer, maintain
  per-type counters during ingest instead of restoring a query-time full scan.
- **end branch** → `routes/hyperedges-by-end` (`routes.clj:1215-1244`): if
  `end` is UUID-shaped, it is resolved via `:entity/id` → `:entity/name`
  first (`routes.clj:1195-1213`); then exact match against the flat
  `:hx/endpoints` vector. An optional `type` filters `:hx/type` in the same
  query. Sorted by `:hx/id`, limit applied before full-doc hydration.
  **200** `{:hyperedges [...] :count <returned-count>}`.

### POST /api/alpha/memory/projection

Read-only bounded multi-endpoint memory projection. POST is used because the
endpoint vector and temporal basis are a structured query; this route never
mutates the store and does not require a penholder.

Request:

```clojure
{:endpoints ["pattern/a" "pattern/b"] ; 1..20 distinct nonblank strings
 :limit 9                             ; 1..100 per endpoint
 :valid-as-of "..."                   ; optional strict instant
 :system-as-of "..."}                 ; optional strict instant
```

For the current basis, the server reads a revisioned materialized projection
of all current `:memory/assert` components. The projection is built (with a
hard 5000-component ceiling) before the listener starts and is advanced
synchronously after every verified memory assertion overwrite or retraction;
it is not TTL-based and cannot expose a partially warmed route. Explicit
`:valid-as-of` or `:system-as-of` requests bypass the current projection and
perform the bounded bitemporal membership scan plus indexed point hydration.

Each distinct selected component is realized once and results are grouped in
request order. Evidence components contain only identity/provenance fields and
`:evidence/body {:hook ...}`; the full body remains a selection-time concern.

The response includes `:groups`, boundedness/hydration `:audit`, and named
`:timing` stages. Current responses also expose the projection revision and
build time in `:temporal-basis`. `X-Trace-Id`, when supplied, is echoed and
written to request logs. An invalid bound returns 400; expensive-read
contention remains an explicit retryable 503. On the historical path, if
matching cardinality exceeds the request's global bound, the server rejects
the projection rather than returning a silently starved group.

---

## 5. Entities

### POST /api/alpha/entity (alias POST /api/entity)
`app.clj:285-306` → `routes/compat-ensure-entity` (`routes.clj:615-638`)
using `f1w/ensure-entity-doc` (`futon1_write.clj:76-108`).
- Penholder: `compat-penholder`. Body: **required** `:name`, `:type` (missing
  → L4 **400** `{:error {:layer 4 :reason :missing-required ...}}`); optional
  `:external-id`, `:source`, `:id`, `:props` (map → stored as
  `:entity/props`).
- Id minting ("ensure" semantics, stable-by-name): requested `:id` → else the
  **existing** entity with the same `:entity/name` (preferring matching
  `:entity/type`, then lexicographically smallest `:entity/id` —
  dedup-tolerant, `futon1_write.clj:34-60`) → else a fresh random UUID
  string. Doc: `{:xt/id id :entity/id id :entity/name name (+ :entity/type
  :entity/external-id :entity/source :entity/props)}`.
- **Gates — this is the route where everything fires**: `run-write!` with
  `:model` = the entity doc and `:required-keys #{:entity/id :entity/name
  :entity/type}` ⇒ L4 validate **and the L4 canonical-id gate** (fires
  because model has `:entity/type`; e.g. a `:mission/doc` with non-canonical
  id gets 400 `:non-canonical-id` or is queued), L3 penholder, L2
  `validate-entity`, counter-ratchet (`:entity` protected), L0
  verify-materialized. `:claim {:op :compat/futon1-entity}`.
- Success **200**: `{:profile "default" :entity {:id .. :name .. :type <kw>
  :external-id <or nil> :source <or nil> (:props ..)} :tx-id .. :path/id ..}`.

### GET /api/alpha/entity/{id} (alias GET /api/entity/{id})
`app.clj:596-609` → `routes/compat-entity` (`routes.clj:326-341`) →
`f1g/fetch-entity` (`futon1_graph.clj:62-100`): lookup by `:xt/id`, then
fallback by `:entity/name`, then by `:entity/external-id` (deterministic
smallest-id pick on duplicates). Id path segment is URL-decoded.
- **200** `{:profile <x-profile|"default"> :entity {:id :name :type (+
  :external-id :source :props :media/sha256 when present)}}`; **404**
  `{:error "Entity not found" :profile .. :entity-id <id>}`.
- futon1b addition (2026-09-26): when the alias fallback ran (any id that is
  not UUID-shaped), the 404 also carries `:warrant {:warrant/claim :absent
  :warrant/subject <id> :warrant/fields [:entity/name :entity/external-id]
  :warrant/ids [] :warrant/basis {:boot .. :entity-generation n}
  :warrant/issued-at .. :warrant/reused? bool}` — the alias scan completed and
  matched nothing, as of that entity-write basis. A failed scan is an error
  response, never a warranted 404. Repeat lookups under an unchanged basis
  reuse the warrant instead of rescanning; any entity write, batch write or
  retraction retires every warrant. Counters: `/health` → `:alias-warrants`.
  Mechanism and soundness conditions: `futon1b_graph.clj`, "Alias warrants".

### GET /api/alpha/entity?source=…&external-id=…
`app.clj:583-594` → `routes/entity-by-external` (`routes.clj:276-324`). Both
params required (else L4 400). **200** `{:entity <raw-doc>}`; **404** layered
`:not-found`; multiple identity docs → L1 **409** `:external-id-ambiguous`.

### POST /api/alpha/documents/retract
Gated batch retraction for substrate-maintenance clients. Body requires
`:documents`, a non-empty sequence of `{:table :entities|:hyperedges|:relations
:id <non-blank-string>}` maps (`:relations` since 2026-08-13 —
`futon1b_graph.clj` `retractable-tables`), plus the normal penholder. The entire request is
validated before the first write, duplicate table/id pairs are coalesced, and
the batch is committed in one XTDB transaction. Every requested document is
then read back as absent; a surviving document fails at L0 with **503**
`:postcommit-retraction-failed`. Missing documents are an idempotent success.
Success **200**: `{:ok true :count N :documents [...]}`.

### GET /api/alpha/entities/latest?type=…&limit=…
`app.clj:611-618` → `routes/compat-entities-latest` (`routes.clj:343-357`).
- `type` **required** (string like `"pattern/library"`; missing → L4 400).
  `limit` parsed with `Long/parseLong` **unguarded** (bad value → 500);
  default effectively 1 (`max 1 (or limit 1)`).
- De-dupes by `:entity/name`, sorts by name, takes `limit`, normalizes.
- `type=pattern/library` (changed 2026-08-23): returns the whole library.
  Each entity carries `:sigiled? <bool>` (has a `:pattern/has-sigil` relation
  whose `:relation/src` equals its `:entity/id`), and the envelope carries
  `:sigil-join {:patterns n :relation-srcs m :matched k}`. `:matched 0` with
  `:patterns > 0` means the join is broken (the 08-14 slug re-ingest orphaned
  UUID-keyed relations), not that the library is empty. Before this change
  the join was a membership filter and Zone served `{:entities []}` / 200.
- **200** `{:profile .. :type "pattern/library" :entities
  [<normalized-entity> ...]}` (`:type` echoed as string without colon).

---

## 6. Relations

### POST /api/alpha/relation (alias POST /api/relation)
`app.clj:308-329` → `routes/compat-upsert-relation` (`routes.clj:640-670`)
using `f1w/upsert-relation-doc` (`futon1_write.clj:141-181`).
- Penholder: `compat-penholder`. Body: **required** `:type`, `:src`, `:dst`
  (missing → L4 400 `:missing-required`); optional `:provenance` (map),
  `:props` (map — if `:props` present and `:provenance` absent it is
  normalized to `:provenance {:note (:label props) :props props}`,
  `routes.clj:646-653`), `:id`.
- Endpoint resolution (`futon1_write.clj:110-122`): src/dst may be an entity
  **name**, an `:entity/id`, a raw UUID string, or a map with
  `:id`/`:entity/id`/`:name`. Unresolvable → 500 "relation requires
  resolvable src/dst and type".
- **Id minting** (stable, idempotent): `"rel|" src-id "|" type-sans-colon
  "|" dst-id "|" (note or "") "|" (order or "")` (`stable-relation-id`,
  `futon1_write.clj:130-139`), where note/order come from `:provenance`.
- Stored doc has **both** key spellings: `:relation/src`+`:relation/dst` and
  `:relation/from`+`:relation/to`, plus `:relation/id`, `:relation/type`,
  `:relation/provenance` (`futon1_write.clj:165-173`).
- Gates: `run-write!` with `:model (select-keys doc [:relation/id
  :relation/from :relation/to])`, same `:required-keys` ⇒ L4 validate + L3
  penholder + **L2 `validate-relation`** + counter-ratchet (`:relation`
  protected) + L0. No canonical-id gate. `:claim {:op
  :compat/futon1-relation}`.
- Success **200** `{:profile .. :relation {:id :type :relation/type :src-id
  :dst-id :provenance} :tx-id .. :path/id ..}` (public `:type` prefers the
  keyword derived from provenance `:note`).

(Batch variant `POST /api/alpha/relations/batch` — `app.clj:332-341`,
`routes.clj:672-745` — takes `{:relations [...]}`, same per-item shape,
single tx via `run-open-world!`; endpoints must already exist in the store
or L2 500 `:missing-endpoint`; returns `{:profile :count :relations :tx-id
:path/id}`.)

**Futon1b port (2026-07-16, `futon1b-graph/write-relations-batch!`):** the
batch variant is now served on :7073. Deviations, mirroring the single
route's: success envelope carries `:rescue` (map of rescued ids → stage)
instead of `:tx-id`/`:path/id`; the whole batch validates and resolves
endpoints before the first write, commits in one `execute-tx`, and every
doc is verified by read-back (XTDB 2 batch puts can drop rows silently) —
absent docs escalate through the per-doc rescue ladder, L0 503 if
unrescuable. §6 batch endpoint-existence is enforced for resolved ids
(stricter than the single route's uuid pass-through). Empty or non-map
`:relations` → L4 400 `:invalid-relations-batch`.

### POST /api/alpha/entities/batch (Futon1b)

Takes `{:entities [<per-item shape of POST /api/alpha/entity> ...]}`. All
items run the single-entity name/type validation, ensure-by-name id selection,
canonical-id gate, document construction, and distinct-type registration. All
entity validation completes before the first entity write: an invalid item
rejects the whole batch with no entity sibling committed. Valid entity docs
commit in one `execute-tx`, then **every document is read back**. Any absent
document escalates through the same per-document rescue ladder as the single
route and an unrescuable absence throws L0 503. Type-catalog registration runs
after verified entity persistence and may perform its own verified writes.

Success is `{:profile "default" :count n :entities [...]}` with optional
`:queued? true` and `:rescue {entity-id stage}`; it deliberately has no
`:tx-id`/`:path-id`. Missing `:entities` is L4 400 `:missing-required`; empty,
non-sequential, or non-map items are L4 400 `:invalid-entities-batch`.

Atomicity is phase-specific: validation failure is all-or-nothing because it
precedes the transaction. A transport/commit or post-commit rescue failure is
indeterminate rather than rollback-atomic; callers must read back the returned
or requested entity ids before retrying.

---

## 6a. Backend-neutral graph extensions (2026-07-13)

The authoritative Futon1b substrate additionally exposes three semantic
operations needed by consumers that formerly dereferenced Futon1a's embedded
XTDB node. These routes expose graph meanings rather than XTDB query forms:

- `GET /api/alpha/entities?type=…&limit=…&after=…&include-total=…&ordered=…` returns raw
  typed entity documents in stable `xt/id` order. `:count` is the true total
  for the type, not the returned window size; a full bounded window includes
  `:next-cursor` for the following request. Legacy top-level domain fields and
  newer `:entity/props` fields remain interpretable.
  `include-total=false` skips the total, which is a second full scan of the
  type (`TN-entities-speedups-2026-09-26.md`); `:count` is then the typed
  absence `{:absent :not-requested}` — a caller must not read it as `0`. The
  default is `true`, unlike `/api/alpha/hyperedges`, where the total has always
  been opt-in (§4): the two routes share the parameter's name and spelling, not
  its default, because this route has always returned a total.
  `ordered=false` drops the window's ordering, which is the other full scan
  (same note §2). The page is then an arbitrary but bounded slice of the type
  and carries **no** `:next-cursor`, because the ordering is what a cursor
  resumes; asking for `after` together with `ordered=false` is refused
  `400 {:error {:layer 4 :reason :unordered-page-has-no-cursor}}` rather than
  served, since paging an unordered read both skips and repeats rows. Default
  `true`, spelled like `include-total`.
- `GET /api/alpha/relations?type=…|types=a,b&from=…&to=…&limit=…&hydrate=true`
  returns matching relations. `hydrate=true` adds the referenced entity
  documents once, avoiding N+1 endpoint lookups. Filters are conjunctive;
  `types` is the sole disjunction.
- `POST /api/alpha/graph/inhabited` with `{:bindings [{:kind :entity|:hyperedge
  :type … :endpoint-types […]} …]}` returns the bindings in order with an
  authoritative `:inhabited?` boolean. Hyperedge endpoint constraints preserve
  the former existential Datalog semantics.
- `POST /api/alpha/memory/assert` takes `{:evidence <§3 evidence write>
  :hyperedge <§4 hyperedge write>}`. Both documents are built and validated
  before mutation; the hyperedge must have type `:memory/assert` and its
  `:hx/endpoints` must contain the evidence id. The evidence and hyperedge
  documents commit in one `execute-tx`, then both are read back. An absent
  document uses its existing table-specific rescue ladder and a remaining
  absence is L0 503 `:postcommit-missing-memory-assert`. Evidence duplicate-id
  behavior remains 409, including an identical pair re-post. Success is 201
  with `{:ok true :evidence/id … :hx/id … :entry … :hyperedge …}` and optional
  `:rescue {document-id stage}`; it exposes no raw transaction identifier.

Graph writes continue through the existing gated entity, relation, and
hyperedge routes. There is deliberately no raw transaction or evict endpoint.

## 7. Census

### GET /api/alpha/census?type=… | ?entity-type=…
`app.clj:407-411` → `routes/census` (`routes.clj:162-185`).
- Exactly one of `type` (an `:hx/type`) or `entity-type` (an
  `:entity/type`); `type` wins if both. Neither → **400** `{:error "census
  requires ?type=<hx-type> or ?entity-type=<type>"}`.
- Bound-type indexed count pushdown (`routes.clj:154-160`) — no doc
  materialization. **200** `{:type <param-string-as-sent> :kind
  :hyperedge|:entity :count <n>}`.

---

## 7a. Write log (2026-09-24, read-only)

### GET /api/alpha/write-log?limit=N&kind=put-failed|shape

The rescue/failure record behind §1's rescue ladder, served from memory.
`{:ok true :count n :file <path or nil> :entries [...]}`, oldest first, at
most `limit` (default 50) entries. `:put-failed` entries carry `:at :table
:xt/id :stage :message`; `:shape` entries carry `:at :doc-type :key
:value-preview :reason` (reasons prefixed `rescue-1:`/`rescue-2:` come from
the ladder; `transform:` from the pre-put reshape on entity, relation and
hyperedge writes). `:file` names the durable copy the server appends
to beside the store (`write-log.edn`, one EDN map per line, not capped).
Non-GET → 405. Adds no write behaviour; success envelopes are unchanged.

## 8. Types

### GET /api/alpha/types (also bare GET /types)
`app.clj:655-657, 698-700` → `routes/list-types` (`routes.clj:145-153`).
- **200** `{:types [<type-doc> ...]}` — every doc with `:type/kind`, pulled
  full (includes `:xt/id`, `:type/id` keyword, `:type/kind`
  `:entity|:relation|:intent`, optional `:type/parent`, `:type/aliases`),
  sorted by `kind|id`.

### POST /api/alpha/types/parent (also bare /types/parent)
`app.clj:659-661` → `routes/types-parent` (`routes.clj:187-219`). Body-only
penholder (**no header fallback**). Body: `:penholder`, `:type/id`,
`:type/kind` required (L4 400 if missing); `:type/parent` optional (nil
clears). **200** `{:tx-id .. :path/id ..}`.

### POST /api/alpha/types/merge (also bare /types/merge)
`app.clj:663-665` → `routes/types-merge` (`routes.clj:221-257`). Body:
`:penholder`, `:type/id`, `:type/kind`, `:type/aliases` (must be sequential,
else L4 400 `:invalid-type-aliases`). **200** `{:tx-id .. :path/id ..}`.

---

## 9. Snapshot

### POST /api/alpha/snapshot (alias POST /api/snapshot)
`app.clj:414-428` → `routes/snapshot-save` (`routes.clj:962-978`) →
`snapshot/export-graph-snapshot` (`snapshot.clj:111-183`).
- **No penholder** (filesystem export only). Body: `:scope` (string or
  keyword; default `"all"`), `:label` (optional).
- **Valid scopes** (`snapshot.clj:122-126`): `"all"` (entities+relations,
  snapshot-id `snap-<epoch-ms>`), `"latest"` (same doc set, fixed id
  `latest` — overwrites), `"hyperedges"` (all `:hx/id` docs via lazy
  `open-q`, fixed id `hyperedges`), **`"evidence"`** (all `:evidence/id`
  docs via lazy `open-q`, fixed id `evidence`; F5 sessionless-inclusive).
  Invalid scope → L4 **400** `:invalid-snapshot-scope`.
- Writes `<data-dir>/snapshots/<id>.edn` containing `{:snapshot/id
  :snapshot/scope :snapshot/label :snapshot/created-at <ms> :counts :docs
  [...]}`; `java.time.Instant` values serialized as `#futon1a/instant "..."`
  tagged literals (`snapshot.clj:39-52`).
- **200** `{:ok? true :snapshot/id <id> :snapshot/file <path> :counts
  {...}}` — counts per scope: all/latest `{:docs :ids :entities
  :relations}`, hyperedges `{:docs :ids :hyperedges}`, evidence `{:docs :ids
  :evidence :sessionless}`.

### POST /api/alpha/snapshot/restore
`app.clj:430-454` → `routes.clj:980-1004` →
`snapshot/restore-graph-snapshot!` (`snapshot.clj:202-268`). Penholder via
`compat-penholder`. Body: `:scope`, `:snapshot/id` (defaults to `"latest"`
when scope=latest; required otherwise). Re-ingests all docs through
`run-open-world!`. **200** `{:ok? true :tx-id :path/id :counts
:snapshot/id}`.

---

## 10. Patterns activation

### GET /api/alpha/patterns/activation
`app.clj:955-1009` (inline). Params: `since` (inclusive, lexicographic vs
`(str :evidence/at)`), `limit` (int, caps pattern count).
- Scans **all** evidence, keeps entries whose `:evidence/body` has `event ==
  "context-retrieval"` (checks both keyword and string key), explodes each
  body's `:results` into per-pattern activations, groups by result `:id`.
- **200**:
```clojure
{:window-since <since|nil>
 :total-retrievals <n>            ; matching evidence entries
 :pattern-count <n>
 :patterns [{:id <pattern-id> :title <str|nil> :count <n>
             :avg-score <double|nil> :last-fired <iso-str>
             :activations [{:id :title :score :at :session-id
                            :evidence-id :agent-id   ; = :evidence/author
                            :query <first-240-chars>} ...]} ...]}  ; newest first
```
- Patterns sorted by `:count` desc.

---

## 11. Gotchas a replacement must reproduce (or knowingly fix)

1. **EDN-first**: futon3c clients that send no headers get EDN back; JSON
   only on `Accept`/`Content-Type: application/json`. JSON output loses the
   keyword colon (`:claim` → `"claim"`) except in `/evidence/sessions`
   `:types`/`:authors` which keep it (stringified with `(str kw)`).
2. **Hyperedge idempotency lives in the id, versions in XTDB**: same
   type+sorted endpoints → same `hx:` id; changed `:hx/props`/`:hx/content`
   → new version of the same doc; identical doc → the no-op guard skips the
   tx and returns `:no-op? true` without `:tx-id`.
3. `x-penholder` header works for all `compat-*` writes but **not**
   `/write`, `/ingest`, `/types/*` (body `:penholder` only there).
4. Missing `hx/type` / bad endpoints on POST /hyperedge return **500** (raw
   ex-info), not 400.
5. `GET /api/alpha/evidence/count` and evidence params
   `before`/`tag`/`include-ephemeral` do **not exist** in futon1a; ephemeral
   is write-side metadata only. futon1b adds count/before/include-ephemeral
   as deliberate extensions (the futon3c EvidenceBackend protocol needs
   them).
6. Evidence GET-by-id ids are not URL-decoded; hyperedge GET-by-id ids are.
7. `entities/latest` `limit` uses `Long/parseLong` unguarded (bad value →
   500); all other numeric params swallow parse errors.
8. Hyperedge scan queries carry a 15s XTDB `:timeout`; census must stay a
   bound-type count-pushdown (a full census scan times out at ~470k docs).

### Write-time origin (M-象-2000 P6o-1)

Evidence writes optionally accept `origin` / `evidence/origin`; absent preserves
legacy behavior. The map is preserved on reads. Required keys: `kind` (operator,
agent, harness, unknown), nonblank `actor`, `writer`, `attributed-author` (must
match author), `authorization` (unknown or a nonblank grant reference),
`recorded-at` (ISO instant), and `basis` (write-time). Optional nonblank string
keys: `source-id`, `surface`. EDN keywords and JSON enum strings are accepted.
Unknown keys, invalid values, missing required keys, or explicit null produce
HTTP 400 with `:error/code :invalid-origin`. The author is never rewritten.
Origin records producer knowledge, not proof of identity or an authorization
grant; missing authority remains unknown. Retrospective attribution is separate.

### Execution harness (M-象-2000 P3-3a)

Evidence POST optionally accepts `harness` / `evidence/harness` (namespaced wins),
a sibling of origin. Absence stays absent on point and LIST readback; no default
is inferred. The closed map accepts `kind`, `basis`, `execution-id`, `reason`,
and `source-ref` only. Kind is `war-machine`, `zai`, `none`, or `unknown`; basis
is `producer-context`. Enum strings normalize to keywords on EDN reads.
Execution-id is required for war-machine; reason is required for unknown. Any
present execution-id, reason or source-ref must be a nonblank string. Zai is
reserved and refused with reason `zai-harness-not-deployed`. Origin and author
are unchanged; this stamp establishes no grant.

Invalid input returns HTTP 400, `error/code: invalid-harness`, with `reason` one of
`invalid-harness-map`, `unexpected-harness-key`, `unknown-harness-kind`,
`invalid-harness-basis`, `zai-harness-not-deployed`, `missing-execution-id`,
`missing-harness-reason`, or `invalid-harness-string`.

`harness-kind` LIST filtering is not implemented in this packet. The field is
preserved in full returned records. There is no harness candidate index; adding
a nested-map post-filter would expand the common scan projection (see
`futon1b_evidence.clj` filter-cols cost note) and needs a separate bounded-query
cost check. Do not rely on an unsupported query parameter to narrow results.

### Reserved Arxana catalogue queries

`POST /api/alpha/arxana/query` with `x-arxana-principal` accepts:

- `{:query/type :records-by-type :type-revision [:design/choice 1]}`
- `{:query/type :records-by-field :type-revision [:design/choice 1]
    :field :applies-to :value :demo/example}`

Both accept optional `:valid-time` (UTC ISO milliseconds, as for record-by-id)
  and `:limit` (default 50, clamped 1–200). A type coordinate is a two-element
  vector of keyword and positive integer; field names are keywords, never
  submitted query fragments. Results are `{:status :ok :records [...] :limit n
  :truncated? boolean :watermark sequence :valid-time instant}`, ordered by ID.
  The XTQL query fetches at most limit+1. An empty type is an empty successful
  result, not missing. A stale sidecar returns `:status :stale-index`; a source
  sequence change during the XTQL read also refuses the result. This watermark
  is not a pinned system-time snapshot or a pagination token.

The field relation `:arxana_clusion_fields` is in **XTDB**, joined to
`:arxana_clusions` at the same valid time. Clusion append transactions project
all asserted-content keys uniformly. Scalar vectors match per distinct element;
scalars match their canonical EDN value; maps and nested values match one whole
canonical EDN value, not their elements. Empty scalar vectors have no field rows.
Fields retain EDN type distinctions (for example, keyword versus string).

Deployment has two steps: restarting enables these reads and projection for
new appends; `futon1b-arxana/backfill-clusion-fields!` must then be explicitly
authorized and run to project pre-existing records. It reads authoritative
clusions across valid-time intervals, preserves those intervals, and writes only
missing derived intervals; a repeated completed backfill performs no transaction.
It is never invoked automatically at startup. **Before that backfill completes,
field-query absence does not establish absence in historical asserted content.**
Type queries do not require the new field relation. No external annotated objects
are projected. No live backfill is part of this change.

The `:attestations` response includes `:total`, `:truncated?`, and
`:next-after`. Existing IDs/order/limit/watermark are preserved (default 50,
maximum 200, newest event-time and ID first). When `:next-after` is non-nil,
pass its `[event-time attestation-id]` value as request `:after`; the next page
contains rows strictly later in that order. The final page has nil
`:next-after`. Both cursor members are opaque strings (historical records may
have an empty event-time); clients must return the pair unchanged. A malformed
cursor is a typed HTTP 400
`:invalid-attestation-cursor`. The watermark and total let callers refuse a
history that changed while pages were read rather than accept a short read.

### Reserved-record fields, ranges and census

`:records-by-field` now accepts `:record-kind`: `:clusion` (default),
`:external-reference`, `:attestation`, `:assessment`, `:attempt`, or
`:mark-occurrence`. Non-clusion requests omit `:type-revision`. Kinds select a
closed server-owned table mapping. Each field row has `:record/kind` and
`:record/table`. The physical table retains its packet-19 name
`:arxana_clusion_fields`, but now covers all six reserved kinds.

Clusions project asserted-content only. Other kinds project top-level fields
except id/transport, retaining whole maps and exposing one map level as a
lossless two-key field path. Example: `{:query/type :records-by-field
:record-kind :attestation :field [:method :check/id] :value "check-X"}`.
Deeper maps remain whole canonical EDN. This avoids ambiguous dotted-key
renaming. Numeric scalar/vector elements additionally carry `:field/number`;
that column is absent (reads nil) for other values. Numeric strings are not coerced.

Range request example:

```clojure
{:query/type :records-by-field-range :type-revision [:span 1]
 :field :start :lower {:value 0 :inclusive? true}
 :upper {:value 25 :inclusive? false}
 :valid-time "2026-09-01T00:00:00.000Z" :limit 50}
```

Both finite numeric bounds and both boolean inclusivity flags are required.
Reversed bounds are refused. Duplicate matches are removed before limit+1;
response shape and temporal handling match equality queries. Half-open span
intersection [15,25) is start<25 AND end>15: intersect the two result sets only
when both bounded responses are complete. No multi-field interval join is
introduced in this packet.

`:type-census` accepts valid-time and limit (default 50, clamp 1–200). It returns
`:counts`: `{:record-kind :clusion :type-revision [type version] :count n}` for
populated clusion revisions and `{:record-kind kind :count n}` for each other
kind, including zero counts. Also returned: limit/truncated?, valid-time,
system-time and watermark. Counts run in XTQL at a shared valid/system instant;
the cap bounds output buckets. Watermark is the existing C3 sequence, not an
all-table change counter; system-time identifies the census snapshot.

`backfill-record-fields!` explicitly projects all six authoritative tables,
preserves valid-time intervals, and upgrades old field rows with kind/table/
numeric columns. `backfill-clusion-fields!` delegates to it for compatibility.
No authoritative record content or ID changes. No backfill runs automatically;
old equality/range projections require this separately authorized upgrade.

### Edge-join registry snapshot

The closed edge-join vocabulary is now the merge of its original shapes and
`data/arxana/edge-join-shapes.edn`. The latter is generated data: every futon3c
registered clusion revision with at least two roles. futon1b loads EDN only and
has no runtime dependency on futon3c. If an exported role set disagrees with a
legacy entry, namespace loading fails with `:arxana/join-shape-conflict` naming
the type. Unknown types remain refused; no arbitrary columns or XTQL are accepted.

Regenerate from the futon3c checkout:

```
clojure -M -m futon3c.arxana.join-registry /path/to/futon1b/data/arxana/edge-join-shapes.edn
```

`futon3c.arxana.join-registry-test` compares that committed resource with the
current registry. For review of paired worktrees, select the candidate resource
with `-J-Dfuton1b.join-snapshot=/absolute/path/to/edge-join-shapes.edn`; without
that override it uses the futon1b dependency's classpath resource. Refresh and
review both repositories together when adding multi-role clusion revisions.

### Span overlap in one query

```clojure
{:query/type :records-by-span-overlap
 :type-revision [:span 1] :start-field :start :end-field :end
 :interval :half-open :start 15 :end 25
 :valid-time "2026-09-01T00:00:00.000Z" :limit 50}
```

The optional `:record-kind` has the same closed vocabulary/default as field
queries; non-clusions omit type-revision. Start/end fields accept the same
keyword or two-key path coordinates. `:interval` defaults to `:half-open`,
currently the only accepted convention. Query endpoints must be finite numbers
with start < end; field coordinates must differ.

One XTQL query joins both numeric field rows and the authoritative record at
the same valid time. It requires stored-start < query-end, stored-end >
query-start, and stored-start < stored-end. Missing fields, boundary-only
contact, and zero/reversed stored spans are not returned. Fields should be
scalar start/end values; multi-valued fields have existential join semantics,
not a pairing of vector elements.

Deduplication and limit+1 occur after the overlap predicate, so `:truncated?`
refers to the actual overlap set. Response shape matches field queries and
additionally names `:interval`. This replaces client intersection of two capped
candidate lists; it does not remove the need to inspect the final truncation
flag. Historical reads require the separately authorized field backfill.

### Arxana batched reads (Packet 32)

These use `/api/alpha/arxana/query` and the existing principal authentication.
No write or sidecar repair is performed by these operations.

- `:attestations-by-subjects`: `:subject-ids` vector (at most 1000 strings),
  `:limit` 0..200 (default 200). `:results` contains each distinct requested
  `:id`, `:attestation-ids` newest first, `:total`, `:limit`, `:truncated?`.
- `:role-reverse-many`: `:endpoint-ids` with the same bounds, `:edge-type`
  `[keyword positive-integer]`, `:endpoint-role` keyword; same response with
  `:edge-ids`. Limit 0 is a count-only response; nonempty sets remain marked
  truncated. Both operations use fixed 100-slot SQLite statements with bound
  parameters and a source/index watermark check. They are current-index reads,
  not as-of reads; hydrate candidates at the desired valid time.
- `:records-by-ids`: `:record-ids` vector (at most 1000 strings), optional
  millisecond `:valid-time`. `:results` has each distinct requested
  `:record-id`, `:status :ok` and `:record`, or `:status :missing`.
  Fixed 50-id parameterized XTQL filters cover the six reserved tables at the
  same valid time. Empty input returns empty results. The result is not capped
  below the accepted input size. This is not a cross-table system-time snapshot.
- `:count-by-field`: clusion `:type-revision`, `:field`, `:value`, optional
  `:valid-time`, with the same field coordinates and canonical equality as
  `:records-by-field`. Returns exact distinct `:total`, without the 200-row
  result cap, and `:truncated? false`. It joins the authoritative clusion and
  field rows at the requested valid time.

Set batches return `:status :stale-index` if the sidecar is behind or the source
moves during acquisition. A caller must inspect each result's truncation flag;
missing keys are explicit zero-total sets. Invalid shapes are typed refusals.
