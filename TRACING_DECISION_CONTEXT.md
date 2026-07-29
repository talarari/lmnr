# AI Tracing — Decision Context

Reference base for ongoing discussion. **Deliberately not a decision.** Requirements
live in `TRACING_REQUIREMENTS.md`.

Findings marked **[src]** were read directly from source — `talarari/langfuse` @ `90b98d0`
and `talarari/lmnr`. Everything else is docs, vendor material, or inference, and is
labelled as such. Ecosystem facts are current as of **July 2026** and this space moves
fast; re-verify before acting on anything time-sensitive.

---

## 1. What we're actually trying to buy

Three levels as real queryable entities (span → trace → thread), in a store we can
query arbitrarily, with our own code running evals against them.

The recurring discovery across this evaluation: **no product delivers all three.**
Every candidate delivers spans and traces well, threads partially, and own-code
evaluation with caveats. The open question is therefore not "which product" but
**how much of the substrate we own versus rent** — see §5.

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
field on trace evaluators only (`traceFilterUtils.ts`).

**Evaluator input is a config-defined projection, not the trace.** Code evals receive
`ExtractedVariable[] { var, value, environment }`. For a TRACE target,
`extractVariablesFromTracingData` resolves each variable's `selectedColumnId`, fetches via
`getTraceById`, and pushes `parseDatabaseRowValue(trace, mapping)`. Code evals preserve
**original typed shapes**; stringification happens only at the LLM-judge boundary. To go
deeper, map the trace id and have the Lambda call back — which the Lambda dispatcher makes
possible.

**Evaluator scheduling:** filters evaluate in-memory against a cached trace with a DB
fallback for complex ones; sampling percentage per evaluator; `JobTimeScope: NEW | EXISTING`
so evaluators can run on historical data, not prospective-only.

**Sessions are query-time only.** No ClickHouse session table, not in the blob export.
Aggregated by `sessions-ui-table-service.ts` — SQL reproduced in §6.

**Other:** self-hosted has no hard rate limits ("depends on your infrastructure"). Metrics
API v2 caps at 1000 rows and forbids grouping by `id` / `traceId` / `userId` / `sessionId`
— a dashboard API, not an analytical engine. Langfuse states plainly the ClickHouse schema
is **not a stable API contract**.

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

Genuine reservations: sessions are a `session_id` grouping column rather than an entity, and
it is the smallest vendor under consideration by a wide margin.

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

**Discussion note:** C was the direction the conversation was heading when this document
was written, because it dissolves the own-data-versus-have-a-product tension rather than
trading one off. It is not a decision. The strongest argument against it is operational
cost for a team that may not want two systems; the strongest argument for it is that the
DIY half (§6) is work we established we must do anyway.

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

Trace-level evals can arrive via Langfuse's code-eval dispatcher and thread-level via our
sweep — **the same evaluator codebase, two trigger sources.** That symmetry is what keeps
this one system rather than two.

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
| 8 | Reframe: what we want is materialised traces in an owned SQL store | Current framing. Leads to §5 |

---

## 8. Open questions

**Blocking a decision:**

- **Cost model.** Current LangSmith spend, or a quoted Enterprise number, versus ClickHouse
  infrastructure plus operator time at real volume. Not yet run. Most likely single input to
  change the answer. Note LangSmith bills per *trace* and a trace is one agent turn, so long
  threads multiply fast.
- **Does the app have a clean turn-completion point?** Determines whether app-emitted
  boundaries are a small change or a rearchitecture. Highest-leverage unknown for §6.
- **How much of the eval surface is genuinely thread-level** (coherence, frustration,
  multi-turn task success) versus span/turn-level? Changes how much §6 matters.

**Needs testing before relying on:**

- Session query performance at our volume — it is a query, not a table.
- Whether deepagents subagent nesting and plan/step hierarchy survive into any non-LangSmith
  backend. Looks fine in demos; likely wrong on real agents.
- `genainormalizer` coverage for our specific instrumentation.
- Langfuse ClickHouse schema churn across an actual upgrade, if we go with A or C.

**Worth watching:**

- Langfuse BYOC / direct-ClickHouse-access roadmap item — would materially favour A.
- GenAI semconv reaching 1.0 — would lower the cost of B.
- Opik TypeScript parity — would put the only thread-native eval engine back in scope.
