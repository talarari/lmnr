# AI Tracing Platform — Recommendation

Companion to `TRACING_REQUIREMENTS.md`. Findings below marked **[verified in source]**
come from reading `langfuse` (fork @ `90b98d0`) and `lmnr` directly, not from docs.

---

## Headline

**Stay on LangSmith as primary. Do not build an abstraction layer over it.**

The case for migrating is weaker than it first appears. LangSmith already has OTLP
ingest, bulk Parquet export to S3, a feedback API for pushing external eval scores,
TypeScript custom evaluators, an official MCP server, and threads. The gap versus
alternatives is **commercial structure** — self-hosting is Enterprise-only, cloud is
per-trace metered — not capability. And your stack is deepagents/LangGraph, which
LangSmith renders natively because the same company builds both. That is a real
feature you cannot obtain through any standard interface.

Three things to do anyway, in priority order.

---

## 1. Move the portability hedge to the data layer

This is the central recommendation and it reframes requirement 8.

**Instrumentation portability costs features.** The GenAI semantic conventions are
still in Development status — no 1.0, names still changing. There is no standard for
trace assembly, for scores, or for agent structure. deepagents' plan steps and
subagent delegation have no OTel representation at all. Normalizing to a moving spec
to reach a lowest common denominator would render your agents *worse* than your
incumbent does today.

**Data portability costs nothing.** Turn on LangSmith bulk export to S3 in Parquet.
That gives you:

- Your traces in an open columnar format in your own bucket, independent of any vendor.
- The unmetered high-scale query layer from requirement 2 — load into ClickHouse or
  DuckDB and query without rate limits or per-query billing.
- Real insurance: not "can I re-point instrumentation" but "do I still have my data
  and can I still query it."

**Verify before relying on it.** Export is gated at Plus/Enterprise, has a 72-hour job
timeout, had failures reported in May 2026, and there is an open issue about small
exports running slowly. Test at production volume early — if it is flaky at your scale,
this recommendation weakens materially and the calculus shifts toward migrating.

## 2. Fix the eval pipeline where you are

Your complaint about LangSmith's online evals being click-ops does not justify a
migration. Run your own pipeline against the data. This works today with no platform
change and is the fastest available win.

### The assembly problem, and how to sidestep it

Fanning out OTel spans gives you **flat spans**. OTel emits spans as they complete —
children before parents — and there is no "trace complete" event in the protocol.
A thread spanning turns over hours has no completion signal that could exist even in
principle. The assembly is the product; the exporter gives you raw material.

What is actually streamable:

| Level | Streamable? |
|---|---|
| Span | Yes, natively. Covers more than expected: PII, toxicity, tool-call schema validity, cost anomalies, latency outliers. |
| Trace | Needs buffering by `trace_id` plus a completion heuristic. |
| Thread | No. Unbounded in time. |

**Recommended approach: emit turn boundaries from your application.**

Your app knows what OTel does not — the request returned, the turn ended, the thread
id. Emit an explicit `turn.completed { traceId, threadId, ... }` alongside tracing.

```
app ──┬─→ LangSmith                    (storage, UI, native deepagents rendering)
      └─→ turn.completed → your queue → eval worker → score → LangSmith feedback API
```

This is not polling and not a heuristic. It is the one piece of information the span
stream structurally lacks, coming from the only place that has it. Rate is one event
per turn, so the id-then-fetch amplification you were worried about does not apply.

Stronger still: at end-of-turn your app already holds the assembled conversation in
memory. For many evals you can emit the payload directly and skip the fetch entirely.

**Limitation to plan around:** with deepagents, your top-level handler may not retain
subagent internals. This covers turn-level evals cleanly; anything needing deep nested
state still goes through the platform API.

**This is the decision gate.** If your app has a clean turn-completion point, this is a
small change and the best answer available. If turns are interleaved or streaming
enough that the boundary is fuzzy, it is a rearchitecture and the fallback is the
accumulate-and-re-evaluate pattern below.

### Reference pattern if you must build continuous evaluation

Laminar solves this server-side and it is worth stealing conceptually **[verified in
source]**. It never waits for a trace to finish. Every incoming batch is merged into an
accumulated trace row (`upsert_trace_statistics_batch` — `span_names` merged with JSONB
`||`, tokens and cost via `+ EXCLUDED`), and filters are evaluated against
**accumulated state ∪ current batch** (`matches_filters(&self, spans, filters)` where
`self` is the merged trace; see the explicit comment at `db/trace.rs:207`).

You trade "detect completion" for "fire exactly once" — continuous re-evaluation,
earliest-possible firing, and the dedup burden moves to trigger-side bookkeeping, which
is a much easier problem.

Note this exact capability is Laminar's closed-source `signals` feature — the OSS repo
ships 42 lines of stubs **[verified in source]**. No OSS product hands you a stream of
assembled traces.

## 3. Trial Langfuse as a second sink — cheaply

Not a migration. A measurement, roughly ten lines.

You have two fan-out paths that need no re-instrumentation:

- **`LANGSMITH_OTEL_ENABLED=true`** — LangSmith ships end-to-end OTel support with
  documented hybrid fan-out. LangGraph spans emitted this way are standard OTLP.
- **`@langfuse/langchain` CallbackHandler** — LangChain callbacks accept multiple
  handlers; attach alongside the LangSmith tracer, global or via `config` in LangGraph JS.

**Use the callback handler, not the OTel path, for a Langfuse sink.** LangSmith's run
tree has typed runs (llm/chain/tool/retriever/prompt/parser) that OTel GenAI conventions
do not map onto 1:1. The callback handler is purpose-built for LangChain's data model.
Reserve the OTEL flag for reaching general backends — and verify it once, then turn it
off, so you have a tested escape hatch rather than an architecture.

### What to measure

1. **Load one deep multi-subagent deepagents run into both.** Compare the trees side by
   side. Whether plan/step hierarchy and subagent nesting survive the callback handler
   is exactly the kind of thing that demos fine and is wrong on real agents.
2. **Thread retrieval** — ask for a multi-turn conversation as an object with aggregates.
3. **Bulk export at volume** — per §1.
4. **Point Claude Code at each MCP server** and ask for your most expensive agent pattern
   last week. This tells you more about requirement 5 than any doc.

---

## Verified findings

### Langfuse **[verified in source]**

**The wide events table is real and matches requirement 1's schema shape.**
`events_full` (migration 0039, with `events_core` + MV in 0040/0041) carries
`trace_id`, `span_id`, `parent_span_id`, `session_id`, `user_id`, `trace_name`, `tags`,
`tool_definitions Map`, `tool_calls Array`, usage/cost as `Map` types with materialized
cost columns, and ZSTD-compressed `input`/`output`. Queryable without joins.

**No trace-level webhooks.** `TriggerEventSource` is exactly
`Prompt | Monitor | ProjectNotification` (`packages/shared/src/domain/automations.ts`).
Nothing fires on traces or observations. This is definitive — requirement 4's preferred
shape is unavailable, which is why §2 recommends app-emitted boundaries.

**Code-based evaluators exist** — a bigger extension point than docs suggest.
`EvalTemplateType.CODE` with configurable `sourceCodeLanguage`, dispatched via
`awsLambdaCodeEvalDispatcher` or `localCodeEvalDispatcher`. Custom code, not just
prompt templates.

**Evaluators can run on historical data.** `JobTimeScope` is `NEW | EXISTING` — not
prospective-only. Filters evaluate in-memory against a cached trace where possible,
falling back to a DB query for complex ones.

**Sessions are computed at read time, not materialized.** There is no ClickHouse session
table — `session_id` columns plus indexes, aggregated by
`sessions-ui-table-service.ts` / `repositories/trace-sessions.ts`. You do not reassemble
it yourself, but it is a query, not a stream, and scale behaviour should be tested.

**Metrics API v2 is a dashboard API, not an analytical engine.** Max 1000 rows, and
`id` / `traceId` / `userId` / `sessionId` cannot be grouping dimensions. Do not plan
analytics on it — that is what §1's Parquet path is for.

**Self-hosted has no hard rate limits** ("depends on your infrastructure"). All published
limits are cloud-only.

### Laminar **[verified in source]**

Strongest engineering on the storage problem: content-addressed dedup (BLAKE3 over
canonical JSON, project-scoped `deduped_content`, dictionary reconstruction at read)
directly attacks the O(n²) conversation-history growth that makes deep agent traces
expensive. Its `query_laminar_sql` MCP tool is the best pure-SQL agent interface I found.

Against it for your requirements: sessions are a `session_id` grouping column rather than
a first-class entity with aggregates — precisely the reconstruction you do not want; the
signals engine is closed; and it is by far the smallest vendor. Worth a third exporter
only if trace depth makes dedup compelling.

### Opik

**Dropped from near-term consideration.** Its own docs point TypeScript teams elsewhere,
and its differentiator — custom Python metrics for thread-level online evals — is in a
language you do not write. Revisit if TS parity lands.

---

## Sequencing

| Order | Action | Blocks on |
|---|---|---|
| 1 | Run the cost model: current LangSmith spend vs. ClickHouse infra + ops time at real volume | Nothing — do this first |
| 2 | Enable bulk Parquet export; load into ClickHouse/DuckDB; test at volume | Plus/Enterprise tier |
| 3 | Determine whether the app has a clean turn-completion point | Nothing |
| 4 | Build eval pipeline on app-emitted boundaries → feedback API | (3) |
| 5 | Add Langfuse callback handler on a sampled slice; run the four measurements | Nothing |
| 6 | Verify `LANGSMITH_OTEL_ENABLED=true` once, then disable | Nothing |

Items 1, 3, 5, 6 are cheap and unblocked. Item 4 is where the durable value is — the
eval pipeline is your code and survives any platform decision, which makes it the right
place to spend engineering effort rather than on a tracing abstraction.

## Open questions

- **Cost arithmetic.** The thing most likely to change the conclusion, and neither of us
  has the numbers. LangSmith bills per *trace*, and in your model a trace is one agent
  turn — long threads multiply the count fast.
- **Does bulk export hold at your volume?** If it is unreliable, §1 weakens and migration
  becomes more attractive.
- **Is the turn boundary clean in your app?** Determines whether §2 is a small change or
  a rearchitecture. This is the single highest-leverage unknown.
- **How much of your eval surface is genuinely thread-level** (coherence, frustration,
  multi-turn task success) versus span- or turn-level? If mostly thread-level, lean
  harder on managed evaluators; if mostly turn-level, your own pipeline covers nearly
  everything.
