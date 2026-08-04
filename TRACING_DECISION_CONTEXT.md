# AI Tracing — Decision Context

Reference base for ongoing discussion. **Deliberately not a decision.** Requirements
live in `TRACING_REQUIREMENTS.md`.

Findings marked **[src]** were read directly from source — `talarari/langfuse` @ `90b98d0`
and `talarari/lmnr`. Everything else is docs, vendor material, or inference, and is
labelled as such. Ecosystem facts are current as of **July 2026** and this space moves
fast; re-verify before acting on anything time-sensitive.

**§2.1 (Langfuse v4 read + eval surfaces) is the newest material** and changes the
weighting in §5. It was written after reading the v4 `observationEval/` subsystem and the
Fern public-API definitions directly.

---

## 1. What we're actually trying to buy

Three levels as real queryable entities (span → trace → thread), in a store we can
query arbitrarily, with our own code running evals against them.

The recurring discovery across this evaluation: **no product delivers all three.**
Every candidate delivers spans and traces well, threads partially, and own-code
evaluation with caveats. The open question is therefore not "which product" but
**how much of the substrate we own versus rent** — see §5.

Sharpened after §2.1: since every option leaves trajectory- and thread-level evaluation to
us, the deciding axis is **which query surface we write that pipeline against** — how
expressive it is, whether it is a supported contract, and whether its supported path is
also its efficient one.

---

## 2. Verified findings

### Langfuse **[src]**

**Traces are materialised.** Real `traces` table, `ReplacingMergeTree(event_ts, is_deleted)`,
partitioned `toYYYYMM(timestamp)`, carrying trace-level `input`, `output`, `session_id`,
`user_id`, `tags`, `metadata`. Migration `0023` adds AggregatingMergeTree views with
`observation_ids`, `score_ids`, and aggregated `cost_details` / `usage_details`.

**Wide events table exists** (migrations `0039`–`0041`): `events_full` / `events_core` + MV.
Carries `trace_id`, `span_id`, `parent_span_id`, `session_id`, `user_id`, `trace_name`,
`tags`, `tool_definitions Map`, `tool_calls Array`, usage/cost as `Map` types with
materialised `calculated_input_cost` / `calculated_output_cost` / `calculated_total_cost`,
ZSTD `input`/`output`. Queryable without joins.

**Blob export ships separate entities**, streamed as native ClickHouse `FORMAT Parquet`
(raw bytes, no JS parse/serialise): `traces | observations | scores | observations_v2`.

**The traces export is attributes only** — this is the important caveat:

```sql
SELECT id, timestamp, name, environment, project_id, metadata, user_id, session_id,
       release, version, public, bookmarked, tags, input, output, created_at, updated_at
FROM traces FINAL WHERE project_id = {…} AND timestamp BETWEEN {…} AND {…}
```

No observation ids, no observations, no cost/token/duration aggregates. The trace
*entity* exists with stable identity — which is the real gain over flat runs — but the
trace *body* is a join on `trace_id`, and aggregates are a `GROUP BY` you run yourself.

**No trace-level webhooks.** `TriggerEventSource = Prompt | Monitor | ProjectNotification`
(`packages/shared/src/domain/automations.ts`). Nothing fires on traces, observations, or
sessions.

**Code evaluators can run our own code, off our own infrastructure.**
`resolveConfiguredCodeEvalDispatcher()` selects on `LANGFUSE_CODE_EVAL_DISPATCHER`:

| Dispatcher | Behaviour |
|---|---|
| `insecure-local` | `node:vm`, allowlisted globals **without** `fetch`/`require`/`net`, TypeScript only, 2s default timeout. Named "insecure" by its authors; `node:vm` is not a security boundary. |
| `aws-lambda` | `LANGFUSE_CODE_EVAL_AWS_LAMBDA_ENDPOINT` + `_NODE_FUNCTION_NAME` / `_PYTHON_FUNCTION_NAME` all configurable. Invokes with the worker's ambient AWS credentials → our account, our VPC, our egress. 10s sync invoke timeout; payload/result byte limits. |

Unset in production returns `null` — code evals silently do not run.

**Eval targets: `TRACE | DATASET | EVENT | EXPERIMENT`.** `EVENT` is observation-scoped
(public API maps `observation` ↔ `EVENT`). **No session target.** `sessionId` is a filter
field only.

**Evaluator input is a config-defined projection, not the trace.** Code evals receive
`ExtractedVariable[] { var, value, environment }`. For a TRACE target,
`extractVariablesFromTracingData` resolves each variable's `selectedColumnId`, fetches via
`getTraceById`, and pushes `parseDatabaseRowValue(trace, mapping)`. Code evals preserve
**original typed shapes**; stringification happens only at the LLM-judge boundary.

**Evaluator scheduling (v3 path):** filters evaluate in-memory against a cached trace with
a DB fallback for complex ones; sampling percentage per evaluator; `JobTimeScope: NEW |
EXISTING` so evaluators can run on historical data, not prospective-only. Completion is a
configured `config.delay` in milliseconds — there is no completion detection, and the
worker's own error copy says to extend the delay when mapped data is missing.

> ⚠️ **The TRACE target is the legacy path in v4.** Everything above describes
> `evalService.ts`, which v4 supersedes with the observation-scoped subsystem in §2.1. Read
> §2.1 before relying on any of it.

**Sessions are query-time only.** No ClickHouse session table, not in the blob export.
Aggregated by `sessions-ui-table-service.ts` — SQL reproduced in §6.

**Other:** self-hosted has no hard rate limits ("depends on your infrastructure"). Metrics
API v2 caps at 1000 rows and forbids grouping by `id` / `traceId` / `userId` / `sessionId`
— a dashboard API, not an analytical engine. Langfuse states plainly the ClickHouse schema
is **not a stable API contract**.

---

### 2.1 Langfuse v4 — read surface and eval surface **[src]**

The single most consequential finding in this document. v4 is retiring the trace as a
materialised object across **storage, public API, and evaluation** simultaneously.
Everything becomes observations plus a predicate.

#### Public API

**The sessions API is deprecated.** Both `list` and `get` in
`fern/apis/server/definition/sessions.yml` carry:

> *"Langfuse v3 is deprecated; this endpoint will be removed in a future release. In
> Langfuse v4, read session data via `GET /api/public/v2/observations?filter=<urlencoded
> sessionId filter>&fromStartTime=<from>&toStartTime=<to>`."*

The docs add: use a bounded time range and **group rows by `sessionId`** instead. `get` also
notes its `traces` array is **not paginated**.

`GET /traces` and `GET /traces/{traceId}` survive with a `fields` parameter (`core` always,
plus `io` / `scores` / `observations` / `metrics`) and a typed JSON filter DSL including
server-computed trace aggregates — latency, tokens, costs. `GET /v2/observations` is
cursor-paginated (max 1000/page) with the same field-group mechanism; `metadata` truncates
to 200 chars unless expanded.

**Consequence:** trace fetching via API is cheap and controllable. Conversations are a
client-side aggregation over a paginated observation list. Same rollup, three costs:

| Path | Session rollup | Contract |
|---|---|---|
| Langfuse public API | N round trips + group in our code | strong (Fern) |
| Langfuse ClickHouse | one `GROUP BY session_id` | none — explicitly not a contract |
| Laminar `POST /v1/sql/query` | one `GROUP BY session_id` | versioned `_v0` views |

Langfuse tells us to treat the API as the stable contract, but for this access pattern the
API is by a wide margin the more expensive path. **We have to pick one.**

#### Evaluation

Two schedulers coexist in the tree — `evalService.ts` handles `[TRACE, DATASET]`,
`observationEval/` handles `[EVENT, EXPERIMENT]` (`fetchObservationEvalConfigs.ts:38`).
Disjoint sets, separate code paths.

**"Trace-level" in v4 is a filter, not a target.** `observationEvalFilterColumns` exposes
`parentObservationId` with filter type `"null"`, backed by
`eventsTableIsRootObservationSql = "(e.parent_span_id = '' OR e.is_app_root = true)"`. An
EVENT evaluator filtered to root observations fires once per trace.

**Evals are scheduled per observation, at ingest, before the write.**
`worker/src/queues/otelIngestionQueue.ts` — step 1 `createEventRecord`, step 2
`scheduleObservationEvals`, step 3 `writeEventRecord`. No trace assembly, no delay timer.

**What an evaluator can see is four fields.** `eventTargetEvalVariableColumns`:

```
input   output   metadata   toolCalls        (+ two experiment-only fields)
```

and the code-eval contract (`codeEvalDispatcherTypes.ts:32`) is exactly:

```ts
export type CodeEvalPayload = {
  observation: { input: unknown; output: unknown; metadata: unknown;
                 toolCalls: ToolCallForEval[] };
  experiment?: { itemExpectedOutput: unknown; itemMetadata: unknown };
};
```

**There is no `traceId`** — not in the payload, not in `DispatchInput.scope`
(`organizationId`, `projectId`, `evaluatorId`), not in `execution` (`jobExecutionId`).
`extractObservationVariables` reads only `observation[internal]` from the single
S3-uploaded object; no DB call, no trace lookup.

**Cross-observation reach was removed.** v3's `variableMapping` carried `langfuseObject` +
`objectName` — "pull `{{context}}` from the observation named `retriever`". The v4 schema
comment states the change outright: *"Unlike trace-based evals, we don't need objectName
since we're directly targeting a specific observation."*

**This retires the Lambda-callback workaround.** §2 previously said we could map the trace
id and have the Lambda fetch the rest. On the v4 EVENT path that is false — the evaluator
does not know which trace it is evaluating.

#### Filter surface lost

| Filter column | v3 `TRACE` | v4 `EVENT` |
|---|---|---|
| name / traceName / userId / sessionId / tags / metadata / version / environment | ✅ | ✅ |
| level | ✅ trace rollup | ✅ this observation only |
| **latency / totalCost / inputCost / outputCost / totalTokens** | ✅ | ❌ |
| **scores_avg / score_categories** | ✅ | ❌ |
| type / **calledToolNames** / **toolCalls** (count) / parentObservationId | — | ✅ |

Identity attributes survive because they're denormalised onto every event row. Aggregates
don't, because a root observation is one span, not a rollup. *"Evaluate traces costing more
than $0.50"* was a config-level filter in v3 and is not expressible in v4.

#### What this means for the evals we actually want

**Tool trajectory** is only evaluable if the trajectory lives on **one** observation. The
events table stores `tool_calls` + a parallel `tool_call_names`, zipped by
`zipObservationToolCalls` specifically so `jsonSelector: $[*].name` works. That covers a
single LLM call with parallel tool calls. It does **not** cover a LangGraph/deepagents loop
where calls are spread across N generation spans — and there is no way to reach them.

Two options remain, and both are ours:

1. **Emit the trajectory as an attribute of one observation.** A per-turn summary span with
   `langfuse.internal.is_app_root = true` matches the root predicate and carries the
   assembled sequence. This is what v4's design steers toward: *if you want trace-level
   semantics, emit a trace-level observation.*
2. **Own the loop** — watermark, assemble, evaluate, write scores back.

**Sampling is per-observation** — `shouldSampleObservation` is a bare
`Math.random() < rate` with no trace-consistent key. Harmless for root-only configs;
incoherent for any multi-observation config with `sampling < 1`.

**Net:** Langfuse's managed scheduler is real and useful for single-observation judges
("was this response toxic", "was this retrieval relevant"). For anything reasoning over a
*shape* — a trajectory, a turn, a conversation — we write the loop regardless of platform.
That collapses most of the managed-evals advantage and makes query-surface quality the
deciding axis instead.

---

### Laminar **[src]**

Read for architectural patterns, and a live candidate on two axes — a versioned `_v0` SQL
contract over assembled traces, and `signals` as an eval trigger (see below).

Two patterns worth carrying forward regardless of whether we adopt it:

**Content-addressed dedup** — BLAKE3 over canonical JSON into a project-scoped
`deduped_content` table, reconstructed at read via a ClickHouse dictionary. Directly
attacks the O(n²) conversation-history growth that makes deep agent traces expensive.
The best answer to that problem found anywhere in this evaluation.

**Accumulate-and-re-evaluate** — never waits for trace completion. Each batch merges into
an accumulated trace row (`upsert_trace_statistics_batch`; `span_names` via JSONB `||`,
tokens/cost via `+ EXCLUDED`), then filters evaluate against **accumulated state ∪ current
batch** (`matches_filters(&self, spans, filters)`; see the comment at `db/trace.rs:207`).
Trades "detect completion" for "fire exactly once" — a materially easier problem.

`signals` — the continuous-eval engine — is **not in the OSS repo** (42 lines of stubs), but
that is a packaging fact, not a blocker: it is available hosted or under licence, and paying
for capability is acceptable. Architecturally it is the closest thing found to "register a
filter and get a stream," since it fires on the ingest path against accumulated trace state
rather than post-write. The filter-evaluation half is OSS and was read directly; the firing
half is not, so treat its behaviour as inferred until trialled.

**There is no REST read API for traces.** No `GET /traces`, no `GET /observations`, no
sessions endpoint — the only handlers under `/v1` for trace data are ingest. The public
read surface is one endpoint:

```
POST /v1/sql/query      Authorization: Bearer <project-api-key>
{ "query": "SELECT ...", "parameters": { ... } }  →  { "data": [ ... ] }
```

**SQL is the API.** The same engine is exposed as MCP (`query_laminar_sql`,
`get_trace_context`), with its tool description generated from `query_engine/schema.rs` —
the same source that builds the SQL editor's autocomplete, so what a coding agent sees is
generated from the registry rather than hand-maintained prose. That is requirement §5
served directly.

The `traces` relation carries `session_id` as a first-class column alongside per-trace
aggregates **materialised at ingest** (duration, input/output/total tokens, cache-read and
cache-creation tokens, reasoning tokens, costs, status, `top_span_*`, `span_names`,
`root_span_input/output`). A session rollup is therefore one server-side query summing
pre-summed numbers.

Guards, all env-tunable and tamper-proof (the validator strips any inline `SETTINGS` from
user SQL): `max_execution_time` 120s, `max_result_bytes` 512 MB, `max_memory_usage`
**0 = unlimited by default** and applied only to `SqlQuerySource::Public`. Rate limiting
uses the `ratelimit:{project_id}` key **shared with ingestion** and is active only when
both `REDIS_URL` and `RATE_LIMIT` are set — so self-hosted default is no limit. First read
path in this evaluation that clears requirement §2 as shipped. On Cloud, note that heavy
analytical reads draw from the same bucket as trace writes.

The validator is a security boundary, not a linter: SELECT-only, blocked functions, the
`project_id` column rejected outright, allowlisted tables only, and every allowlisted table
rewritten to a project-scoped `_v0` view. Two practical consequences: **always bound
`start_time`** (the rewriter derives the `traces_v0` time params from your WHERE and falls
back to epoch-to-2099, running FINAL over the whole project), and **no joins to our own
tables** — Laminar data only.

Payloads are stored inline in ClickHouse (`input`/`output`/`attributes` as ZSTD `String`),
with no S3 offload. Reconstruction goes through a dictionary lookup over the content-dedup
table, so payload columns cost more than they appear to — project narrowly and fetch bodies
by id in a second pass. Oversize ingest batches are dropped with a log line and an `Ok`
return at the 50 MB MQ limit (`traces/producer.rs:166`).

Write-back is thinner than Langfuse: `POST /v1/tag` (trace or span) and the eval-run APIs
(`POST /v1/evals`, `/evals/{id}/datapoints`). There is no per-trace scores API. Given we
want our own eval store anyway, less of a loss than it looks.

Genuine reservations: sessions are a `session_id` grouping column rather than an entity
(no persisted session aggregates, no session-updated signal); alert targets are Slack and
email with **no generic webhook**, so `signals` notifies humans rather than feeding a
service — the integration shape is polling the `signal_events` table, which is at least
small and pre-filtered; and it is the smallest vendor under consideration by a wide margin.

### LangSmith — incumbent, from our own use

- OTLP ingest works, including against self-hosted endpoints.
- `LANGSMITH_OTEL_ENABLED=true` gives documented hybrid fan-out; LangGraph spans emitted
  this way are standard OTLP.
- Bulk Parquet export to S3 exists (Plus/Enterprise, 72h job timeout) — **but in practice
  it is flat runs requiring reconstruction, hard to consume, and OOMs on read.**
- **Evaluators run in a constrained network and cannot delegate to our own code.** This is
  the hard blocker; everything else is preference.
- Self-hosting is Enterprise-only, custom priced. Cloud is per-trace metered.

---

## 3. Ecosystem context (July 2026)

- ClickHouse acquired **HyperDX** (2025) and **Langfuse** (Jan 2026, alongside a $400M
  Series D at $15B). Consolidating general and AI observability onto one engine.
- **OpenTelemetry graduated CNCF** (May 2026). **GenAI semantic conventions remain in
  Development** — no 1.0, names still changing, moved to their own repo in v1.42.0 (June 2026).
- **`genainormalizer` Collector processor** maps OpenInference/OpenLLMetry → GenAI semconv
  v1.41.0 across 60+ frameworks, with custom mappings. Materially reduces the cost of owning
  a pipeline — this was previously bespoke work.
- **Langfuse roadmap** explicitly lists exploring "hybrid or BYOC deployment models for
  customers that need stronger data isolation or **direct ClickHouse access**." Not shipped.
- **Langfuse V4** wide-table modelling claims 3× memory reduction, 20× faster analytical
  queries, up to 200× in places.
- **Arize ADB** syncs traces, evals, and annotations to your warehouse in **Iceberg, hourly**
  — genuinely warehouse-native — but the OLAP backend stays theirs. Phoenix OSS is
  single-node under **ELv2** (not OSI open source; several legal teams treat it like BSL).
- **Braintrust Brainstore** is purpose-built for large nested trace trees; self-host is
  hybrid with the control plane in their cloud. Not open source.
- **Opik** is the only platform found with genuine **thread-level eval targets** (LLM-judge
  and custom Python on whole conversations; Conversation Coherence / User Frustration
  templates). Its TypeScript SDK lags Python and its own docs point TS teams elsewhere.

**No product writes into a ClickHouse we own.** Langfuse self-hosted is the closest
approximation — we own the database, they also use it.

---

## 4. Constraints that will not change by picking differently

Worth stating so we stop re-testing them:

1. **Threads are nobody's first-class entity.** Not materialised, not exportable, not an
   eval target in any candidate that fits our stack. Thread-level work is ours regardless.
2. **Nothing signals a thread is "over."** No such event exists because no such fact exists
   — a user can always return. Any thread evaluation is built on idle timeout, an
   app-emitted close, or re-evaluate-on-turn with supersede semantics.
3. **OTel fan-out yields flat spans.** Spans complete children-first and the protocol has no
   trace-complete event. Assembly is a product feature, not something the exporter gives us.
4. **GenAI conventions are not a stable target.** Normalising to them is a moving cost;
   `genainormalizer` absorbs most but not all of it.
5. **A root span ending is an *application* signal, not a platform one.** A span ends when
   someone calls `span.end()` — the instrumentation decides, and for an agent that means
   the top-level call returning. Three consequences that apply to any OTel-based design,
   not just Langfuse's:
   - **Arrival order is not guaranteed.** `BatchSpanProcessor` flushes on size or timer.
     The root ends after its children in wall-clock time, but parent and children can land
     in the same batch or different ones, in any order.
   - **Siblings may not be queryable when the root lands.** Langfuse schedules evals
     *before* writing to ClickHouse, so even a fetch-back would race the write.
   - **If the root never ends, nothing fires.** Crash, pod eviction, timeout, an abandoned
     streaming turn — no root span is exported, so no root-triggered eval ever runs. A
     delay-timer design would still have fired on whatever landed. This is silent, and it
     hits precisely the traces most worth evaluating.

   Root-span triggering is therefore **more precise when things go well and silent when
   they don't**. Treat it as a good default with an explicit failure-path story, not as a
   free completion signal.

---

## 5. Architecture options

Live options, not a ranking. The axis is how much substrate we own.

### A — Rent it. Self-hosted Langfuse, query its ClickHouse.
Assembled traces, wide events table, full SQL on hardware we own, code evals dispatched to
our Lambda, product UI for debugging deepagents runs.
*Accept:* schema is not contractual and needs re-validation on upgrade; threads materialised
by us; we are a guest in their database.

### B — Own it. Collector + `genainormalizer` → ClickHouse exporter → our schema.
Total ownership, contractual schema because it is ours, arbitrary SQL, no vendor in the
query path.
*Accept:* no product surface — no trace viewer for deepagents, no eval config UI, no prompt
management. We own trace and thread assembly.

### C — Own the substrate, rent the lens. Fan out from one Collector to both.
Our ClickHouse for evals, agent research, and analytics; Langfuse for UI and debugging.
*Accept:* two stores to operate; some duplicated data; the product branch can be sampled.

### D — Own the loop, rent the query surface. Laminar as the store, our scheduler.
One documented endpoint (`POST /v1/sql/query`) for both trace and session work, materialised
per-trace aggregates so rollups sum pre-summed numbers, MCP for coding agents out of the box,
no read rate limit self-hosted. Our watermark loop drives evals; `signals` optionally
pre-filters at ingest.
*Accept:* smallest vendor here; sessions still a grouping column; thinner write-back
(tags / eval runs, no per-trace scores API); no joins to our own tables.

**Discussion note (updated after §2.1).** C was the direction when this document was first
written, because it dissolved the own-data-versus-have-a-product tension. §2.1 shifts the
weighting rather than overturning it.

What changed: the managed-evals advantage that made "rent the lens" attractive largely
does not extend to the evals we actually want. A v4 EVENT evaluator sees four fields from
one observation and does not know its own trace id, so **tool trajectory and thread-level
evaluation are ours on every option in this list.** The question is no longer "which
product runs our evals" but "which query surface do we write them against" — and that is
exactly the axis §2.1's three-way table measures.

Read that way: A and C rent a query surface whose efficient path is explicitly not a
contract. D rents one where the supported contract and the efficient path are the same
thing. B owns both and pays for the whole product surface in DIY.

The strongest argument against C remains operational cost for a team that may not want two
systems. The strongest argument for it — that the DIY half is work we must do anyway — has
gotten *stronger*, but it now cuts toward D as much as C, since if we're writing the loop
regardless, we should write it against the best-contracted surface.

---

## 6. Reusable artifacts

### Thread rollup — extracted from `sessions-ui-table-service.ts` **[src]**

Whatever we pick, this is the shape. Roughly 40 lines and materialisable as an incremental MV.

```sql
WITH deduplicated_traces AS (
  SELECT * EXCEPT input, output, metadata
  FROM traces t
  WHERE t.session_id IS NOT NULL AND t.project_id = {projectId}
  LIMIT 1 BY id, project_id                     -- not FINAL: keeps skip indices usable
),
deduplicated_observations AS (
  SELECT * FROM observations o
  WHERE o.project_id = {projectId}
    AND o.trace_id IN (SELECT id FROM deduplicated_traces)
  ORDER BY event_ts DESC LIMIT 1 BY id, project_id
),
observations_agg AS (
  SELECT trace_id, count(*) obs_count,
         min(start_time) min_start_time, max(end_time) max_end_time,
         sumMap(usage_details) sum_usage, sumMap(cost_details) sum_cost
  FROM deduplicated_observations GROUP BY trace_id
),
session_data AS (
  SELECT session_id,
         groupArray(t.id) AS trace_ids,
         groupUniqArray(t.user_id) AS user_ids,
         count(*) AS trace_count,
         min(t.timestamp) min_ts, max(t.timestamp) max_ts,
         groupUniqArrayArray(t.tags) trace_tags,
         sum(o.obs_count) total_observations,
         -- minIf guard: ClickHouse fills 1970-01-01 on left joins
         date_diff('second',
           minIf(min_start_time, min_start_time > '1970-01-01'),
           max(max_end_time)) AS duration,
         sumMap(o.sum_usage) session_usage,
         sumMap(o.sum_cost)  session_cost
  FROM deduplicated_traces t
  LEFT JOIN observations_agg o ON t.id = o.trace_id AND t.project_id = o.project_id
  GROUP BY t.session_id
)
```

The trace rollup (spans → traces) is the same shape one level down: `GROUP BY trace_id`,
root-span attributes, `sumMap` cost/usage, min/max times.

### Thread-completion triggers

| Trigger | Mechanics | Use for |
|---|---|---|
| Idle timeout | Sweep `now() - max_ts > window AND last_evaluated_at < max_ts` against our own thread table | The workhorse — durable score |
| App-emitted close | New conversation, navigation away, server-side expiry | Best signal where the app has it |
| Turn tick + supersede | Re-score whole thread each turn, newest wins | Sampled, for live thread health |

Note the sweep queries **our** datastore, not a vendor API — which is why it does not
violate the "no polling" requirement.

### Eval pipeline shape

```mermaid
flowchart LR
  TR["traces"] -->|watermark| TH["threads table"]
  TH --> IS["idle sweep"]
  AC["app-emitted close"] --> Q
  TT["turn tick · sampled"] --> Q
  IS --> Q["eval queue"]
  Q --> EV["our Lambda / service"]
  EV --> SC["scores"]

  classDef store fill:#e8f0fe,stroke:#4285f4,color:#111
  classDef trig fill:#fef7e0,stroke:#f9ab00,color:#111
  class TR,TH store
  class IS,AC,TT trig
```

**Revised after §2.1.** The original note here read: *"trace-level evals arrive via
Langfuse's code-eval dispatcher and thread-level via our sweep — the same evaluator
codebase, two trigger sources."* That symmetry only holds for evaluators that fit in
`{input, output, metadata, toolCalls}` on a single observation.

The honest split is now three tiers, and the tier boundary is **what the evaluator needs to
see**, not what level it nominally targets:

| Evaluator needs | Trigger | Runs where |
|---|---|---|
| one observation's io | managed config, root-or-any filter | vendor scheduler → our Lambda |
| a trajectory / whole turn | root observation **carrying** the assembled sequence, or our watermark | our service |
| a thread | idle sweep / app close / turn tick | our service |

Tier 1 is worth renting where a scheduler exists. Tiers 2 and 3 are ours on every option in
§5. Keeping one evaluator codebase behind all three triggers is still the goal — the change
is that the vendor drives fewer of them than assumed.

---

## 7. How the thinking moved

Recorded so we don't re-litigate settled ground.

| # | Position | Why it changed |
|---|---|---|
| 1 | Generic OSS observability (ClickStack, SigNoz, Tempo) | Scope corrected to AI-only; general backends truncate payloads and have no assembly or eval model |
| 2 | Opik — best thread-level online evals | TypeScript constraint surfaced; its TS SDK lags and its differentiator is Python |
| 3 | Langfuse — best TS story, OTel-native SDK | Held up; still a live option |
| 4 | Stay on LangSmith, hedge at the data layer | Rested on bulk export working |
| 5 | LangSmith blocked | Export is flat runs + OOM in practice; evaluators cannot run our code. Both confirmed from our own use |
| 6 | Move to Langfuse — clears both blockers | Holds at trace level; threads remain ours |
| 7 | Traces export is attributes-only | Less turnkey than assumed; body is a join, aggregates are ours |
| 8 | Reframe: what we want is materialised traces in an owned SQL store | Leads to §5 |
| 9 | Langfuse managed evals cover trace level; only threads are ours | Wrong for v4. EVENT evaluators see four fields from one observation and carry no trace id — trajectory and turn-level evals are ours too (§2.1) |
| 10 | Reframe again: the axis is query-surface quality, not managed-eval coverage | Current framing. If we write the loop on every option, pick the surface with the best contract-to-efficiency ratio (§2.1 table, §5 option D) |

---

## 8. Open questions

**Blocking a decision:**

- **Cost model.** Current LangSmith spend, or a quoted Enterprise number, versus ClickHouse
  infrastructure plus operator time at real volume. Not yet run. Most likely single input to
  change the answer. Note LangSmith bills per *trace* and a trace is one agent turn, so long
  threads multiply fast.
- **Does the app have a clean turn-completion point?** Determines whether app-emitted
  boundaries are a small change or a rearchitecture. Highest-leverage unknown for §6.
- **How much of the eval surface fits in one observation's `{input, output, metadata,
  toolCalls}`** versus needing a trajectory, turn, or thread? This is the §2.1 tier
  question and it now decides how much of any vendor's eval product we can actually use.
  Sharper and more answerable than the old "how much is thread-level" framing.
- **Can we emit a per-turn summary observation** carrying the assembled trajectory? If yes,
  tier-2 evaluators collapse into tier 1 and managed scheduling becomes useful again. Same
  underlying unknown as the turn-completion question above — worth answering once.

**Needs testing before relying on:**

- Session query performance at our volume — it is a query, not a table. On Laminar the
  rollup sums pre-materialised per-trace aggregates, which should be cheap; verify.
- **Failure-path eval coverage.** Under root-span triggering (§4.5), crashed and abandoned
  turns produce no eval at all. Measure what fraction of production turns never emit a root
  span before relying on it.
- Whether deepagents subagent nesting and plan/step hierarchy survive into any non-LangSmith
  backend. Looks fine in demos; likely wrong on real agents.
- `genainormalizer` coverage for our specific instrumentation.
- Langfuse ClickHouse schema churn across an actual upgrade, if we go with A or C.

**Worth watching:**

- Langfuse BYOC / direct-ClickHouse-access roadmap item — would materially favour A.
- GenAI semconv reaching 1.0 — would lower the cost of B.
- Opik TypeScript parity — would put the only thread-native eval engine back in scope.
