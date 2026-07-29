# AI Tracing Pipeline — Lego-Block Design

One architecture option, written up for discussion. Not a decision — see
`TRACING_DECISION_CONTEXT.md` for the landscape and `TRACING_REQUIREMENTS.md` for need.

**Design principle: every block is off-the-shelf and individually swappable.** Custom code
only where no standard component exists. Where a product already solves scheduling,
filtering, retry, or storage, we configure it rather than rebuild it.

---

## 1. Why not the mirroring proxy

The alternative under consideration was a transparent nginx reverse proxy at
`LANGSMITH_API_URL` that mirrors run-ingestion calls to our own receiver.

Its good ideas carry over and are kept below: async mirroring, one-service-at-a-time
cutover by config, parallel bake before decommissioning, and the explicit acceptance that
UI-submitted feedback is out of reach.

Reasons to prefer the OTel path:

| | Mirror proxy | OTel fan-out |
|---|---|---|
| Contract | LangSmith's **private, unversioned** wire format | OTLP v1, stable and public |
| Failure mode | New SPOF in front of all AI traffic | Independent paths; either side can fail alone |
| Durability | Hand-rolled — `ngx_http_mirror_module` has no buffer, retry, or DLQ | `file_storage` + `sending_queue` + `retry_on_failure`, four lines of config |
| Run semantics | Sees create-then-PATCH partials; must merge and infer boundaries | Spans with defined completion |
| Ecosystem | Bespoke receiver | Normalizers, exporters, processors |

The proxy's own risk register concedes the core issue: "future SDK changes to the ingestion
call shape could require updates to the receiver." That is a standing tax on a format with
no deprecation cycle, because nobody is meant to read it.

---

## 2. Contract quality — the ranking that drives sink choice

We do not want to *own* a schema. We want to *depend on a public contract*.

| Contract | Versioned | Notes |
|---|---|---|
| **OTLP proto** | v1, stable | Strongest available. The archive format. |
| **Laminar `_v0` views** | `_v0` **is** the version | Kept in sync across four surfaces (validator registry, frontend schema, MCP tool description, CLI help). Cannot break silently without breaking their own SQL editor. |
| **Langfuse Public API / Parquet export** | Versioned | Explicitly designated by Langfuse as the compatibility target. |
| **OTel GenAI semconv** | v1.4x, Development | Public and changelogged, but pre-1.0 and still moving. |
| **OpenInference** | Versioned convention | Arize-maintained, purpose-built for LLM/agent tracing. |
| Collector `otel_traces` | Contrib release process | Moderate — changelogged, but a component schema not a spec. |
| Langfuse ClickHouse schema | No | **Explicitly not a contract.** Do not build on it. |
| LangSmith wire format | No | Private. Not an integration surface. |

---

## 3. Block inventory

| # | Block | Component | License | Custom? |
|---|---|---|---|---|
| 1 | Emit | `LANGSMITH_OTEL_ENABLED=true` | — | No — env var |
| 2 | Receive | `otelcol-contrib` · `otlp` receiver | Apache 2.0 | No |
| 3 | Normalize | `gen_ai_normalizer` processor | Apache 2.0 | No |
| 4 | Enrich | `transform` processor | Apache 2.0 | No |
| 5 | Buffer | `file_storage` ext + `sending_queue` | Apache 2.0 | No |
| 6 | Fan out | `otlp` exporter ×N, `awss3` exporter | Apache 2.0 | No |
| 7 | Eval selection | `filter` processor (OTTL) | Apache 2.0 | No |
| 8 | Trace assembly | `groupbytrace` processor | Apache 2.0 | No |
| 9 | Eval transport | `kafka` exporter (or `awskinesis` / `otlp`) | Apache 2.0 | No |
| 10 | Eval scheduling | Langfuse code-eval dispatcher | MIT | No — config |
| 11 | Eval execution | Your Lambda / service | — | **Yes — your logic** |
| 12 | Thread rollup + sweep | SQL + small worker | — | **Yes — ~100 lines** |
| 13 | Score write-back | Langfuse score API | MIT | No |

Two custom blocks. Block 11 is our evaluation logic, which is inherently ours. Block 12 is
the only piece with no off-the-shelf equivalent anywhere — see §6.

Blocks 7–9 exist only if we take the **direct eval sink** option (§6.1). They are pure
Collector configuration; `groupbytrace` is what makes an eval sink receive assembled traces
rather than loose spans, without us writing assembly code.

---

## 4. Pipeline

### Two stages — LangSmith moves from source to sink

LangSmith appears in this design at different positions depending on stage, and conflating
them **double-writes every trace**. The controlling env vars:

| Stage | Config | LangSmith is | `otlp/langsmith` exporter |
|---|---|---|---|
| **1 · Migration** | `LANGSMITH_OTEL_ENABLED=true`<br/>`OTEL_EXPORTER_OTLP_ENDPOINT=<collector>` | Source **and** direct destination — SDK still writes natively | **Must NOT be configured** |
| **2 · Target** | `LANGSMITH_OTEL_ENABLED=true`<br/>`LANGSMITH_OTEL_ONLY=true`<br/>`OTEL_EXPORTER_OTLP_ENDPOINT=<collector>` | Sink only, fed through the Collector | **Yes** |

Stage 1 is the safe cutover: services keep reaching LangSmith exactly as before while the
Collector path is validated in parallel. Stage 2 makes LangSmith just another sink —
swappable, and the point of the whole design.

**Adding the `otlp/langsmith` exporter while still in stage 1 sends every trace to LangSmith
twice.** Flip `LANGSMITH_OTEL_ONLY=true` in the same change as adding the exporter.

The diagram below shows **stage 2**.

### Dataflow

```mermaid
flowchart LR
  subgraph EMIT["1 · Emit — swappable"]
    direction TB
    E1["LangSmith SDK<br/>OTEL_ENABLED + OTEL_ONLY"]
    E2["OpenInference instrumentation<br/>later · LangSmith-independent"]
    E3["AI SDK v7 native telemetry<br/>where applicable"]
  end

  subgraph COL["2-6 · OTel Collector — gateway"]
    direction TB
    RX["otlp receiver"]
    NRM["gen_ai_normalizer<br/>normalize ONCE"]
    TRF["transform<br/>thread.id"]
    PT["pipeline: traces<br/>batch"]
    PE["pipeline: evals<br/>filter → groupbytrace"]
    RX --> NRM --> TRF
    TRF --> PT
    TRF --> PE
  end

  EMIT -->|OTLP| RX

  PT --> LS["LangSmith<br/>UI · deepagents rendering"]
  PT --> LF["Langfuse<br/>traces · code-eval dispatcher"]
  PT --> S3["S3 archive<br/>raw OTLP · strongest contract"]
  PT -.->|optional| LM["Laminar<br/>_v0 SQL contract · MCP SQL"]
  PE --> KF["Kafka<br/>direct eval sink · replayable"]

  classDef std fill:#e8f0fe,stroke:#4285f4,color:#111
  classDef sink fill:#e6f4ea,stroke:#34a853,color:#111
  classDef opt fill:#f5f5f5,stroke:#9aa0a6,color:#111,stroke-dasharray:4 3
  class RX,NRM,TRF,PT,PE std
  class LS,LF,S3,KF sink
  class LM,E2,E3 opt
```

Normalization happens once, before the split, so every sink and the eval pipeline all
receive well-formed GenAI semconv.

### Eval triggering

Three sources, one evaluator, scores back to one place:

```mermaid
flowchart LR
  LF["Langfuse code-eval dispatcher<br/>config only"]
  KF["Kafka · direct eval sink<br/>config only"]
  SW["Thread sweep worker<br/>~100 lines · the one gap"]
  EV["Your evaluator<br/>Lambda / service"]
  SC["Langfuse score API"]

  LF -->|"trace + observation<br/>backfill capable"| EV
  KF -->|"span + trace<br/>full payload · real-time"| EV
  SW -->|"thread"| EV
  EV --> SC --> Q["Scores queryable<br/>and visible in UI"]

  classDef cfg fill:#e8f0fe,stroke:#4285f4,color:#111
  classDef mine fill:#fef7e0,stroke:#f9ab00,color:#111
  class LF,KF cfg
  class SW,EV mine
```

Yellow is ours to write; blue is configuration.

Normalization happens **once, before fan-out**, so every sink receives well-formed GenAI
semconv. Laminar's ingest parses `gen_ai.*` natively; Langfuse is OTel-native; LangSmith
accepts OTLP.

---

## 5. Configuration

### Collector

```yaml
extensions:
  file_storage:
    directory: /var/lib/otelcol/queue     # durability the proxy design lacked

receivers:
  otlp:
    protocols:
      grpc: { endpoint: 0.0.0.0:4317 }
      http: { endpoint: 0.0.0.0:4318 }

processors:
  memory_limiter:
    check_interval: 1s
    limit_percentage: 80
    spike_limit_percentage: 20

  gen_ai_normalizer:                       # renamed from genainormalizer in contrib v0.153.0
    source: openinference                  # also supports: openllmetry

  transform:                               # normalize the thread key — see §8
    trace_statements:
      - set(span.attributes["thread.id"], span.attributes["session.id"])
          where span.attributes["session.id"] != nil

  batch:
    send_batch_size: 8192
    timeout: 5s

exporters:
  otlp/langsmith:                            # STAGE 2 ONLY — see §4.
    endpoint: https://api.smith.langchain.com/otel
    headers: { x-api-key: ${LANGSMITH_API_KEY} }
    # Requires LANGSMITH_OTEL_ONLY=true on every service already cut over,
    # or LangSmith receives each trace twice.

  otlphttp/langfuse:
    endpoint: https://<langfuse-host>/api/public/otel
    headers: { Authorization: "Basic ${LANGFUSE_BASIC_AUTH}" }   # base64(pk:sk)
    sending_queue: { enabled: true, storage: file_storage }
    retry_on_failure: { enabled: true }

  # optional third sink — versioned SQL contract
  # otlp/laminar:
  #   endpoint: <laminar-host>:8001
  #   headers: { authorization: "Bearer ${LMNR_PROJECT_API_KEY}" }

  awss3:
    s3uploader:
      s3_bucket: ai-trace-archive
      s3_partition_format: year=%Y/month=%m/day=%d/hour=%H
    marshaler: otlp_json

service:
  extensions: [file_storage]
  pipelines:
    traces:                                  # storage fan-out
      receivers: [otlp]
      processors: [memory_limiter, gen_ai_normalizer, transform, batch]
      exporters: [otlp/langsmith, otlphttp/langfuse, awss3]

    traces/evals:                            # direct eval sink — see §6.1
      receivers: [otlp]                      # same receiver, second pipeline
      processors: [memory_limiter, gen_ai_normalizer, transform,
                   filter/evalworthy, groupbytrace, batch]
      exporters: [kafka/evals]
```

One receiver feeds both pipelines — standard Collector behaviour, no duplication of
ingest. The eval pipeline diverges only in its processors and exporter.

### Direct eval sink blocks

```yaml
processors:
  filter/evalworthy:                         # select what is worth evaluating
    error_mode: ignore
    traces:
      span:
        - 'attributes["gen_ai.operation.name"] == nil and attributes["thread.id"] == nil'
        # drop anything with neither GenAI nor thread context; invert to taste

  groupbytrace:                              # spans in → assembled trace out
    wait_duration: 30s                       # completion heuristic — tune, see §9
    num_traces: 100000

exporters:
  kafka/evals:
    brokers: [kafka:9092]
    topic: ai-trace-evals
    encoding: otlp_proto
    sending_queue: { enabled: true, storage: file_storage }
    retry_on_failure: { enabled: true }
```

`groupbytrace` is the block that matters: it buffers spans by trace id and releases them
together, so the eval consumer receives an assembled trace rather than loose spans. That
is the "do not make me reconstruct" requirement solved as **configuration** at the eval
trigger layer. It is still a completion *heuristic* — `wait_duration` is a guess, same as
every other approach to a problem OTel has no signal for — but it is a guess made by a
maintained component rather than by our code.

Kafka is the suggested transport because it gives a replayable log: re-run an eval over
last week by resetting a consumer offset. `awskinesis` or a plain `otlp` exporter into your
own receiver work identically from the Collector's side; the replay property is what
argues for a log.

Verified endpoints: Langfuse OTLP HTTP at `/api/public/otel/v1/traces`
(`web/src/pages/api/public/otel/v1/traces/index.ts`). Laminar OTLP gRPC on 8001 / HTTP
`/v1/traces`, `Authorization: Bearer <project_api_key>` — its `extract_bearer_token` carries
an explicit comment accommodating the stock OTel exporter's lowercase header, i.e. it is
built to be fed by a plain Collector.

### Langfuse code-eval dispatcher → our Lambda

```bash
LANGFUSE_CODE_EVAL_DISPATCHER=aws-lambda
LANGFUSE_CODE_EVAL_AWS_LAMBDA_ENDPOINT=<optional override — any Invoke-compatible endpoint>
LANGFUSE_CODE_EVAL_AWS_LAMBDA_NODE_FUNCTION_NAME=our-eval-executor-node
LANGFUSE_CODE_EVAL_AWS_LAMBDA_PYTHON_FUNCTION_NAME=our-eval-executor-python
```

Invokes with the worker's ambient AWS credentials → our account, our VPC, our egress. This
is the block that clears LangSmith's hard blocker (evaluators that cannot reach our code)
**without** us building a scheduler.

Do not use `insecure-local`: it runs user code in the worker process via `node:vm` with no
`fetch`/`require`/`net`, TypeScript only, 2s default timeout. Unset in production returns
`null` and code evals silently do not run — set it explicitly.

---

## 6. Where to hook the eval pipeline — two options

Our evaluator needs two things: a **trigger** and a **payload**. There are two places to
get them, and they are genuine alternatives worth weighing rather than a foregone
conclusion.

```mermaid
flowchart LR
  COL["OTel Collector"]
  A["Option A · hook on top<br/>filter → groupbytrace → Kafka"]
  PROD["Product<br/>e.g. Langfuse"]
  B["Option B · hook into product<br/>code-eval dispatcher"]
  EV["Your evaluator"]

  COL --> A --> EV
  COL --> PROD --> B --> EV

  classDef mine fill:#fef7e0,stroke:#f9ab00,color:#111
  classDef cfg fill:#e8f0fe,stroke:#4285f4,color:#111
  class A,B cfg
  class EV mine
```

### Option A — hook on top

A second Collector pipeline routes selected traffic straight to our own pipeline, in
parallel with the storage sinks and **independent of every product**.

Blocks: `filter` (OTTL) → `groupbytrace` → `kafka`. All configuration.

*We get:* full span payload, real-time delivery, a replayable log, and selection logic
expressed in OTTL next to the rest of the pipeline. Works with zero products attached, or
with any of them.

*We own:* selection rules, retry semantics beyond what the exporter provides, any backfill
strategy, and score write-back.

### Option B — hook into a product downstream

Use the product's own evaluator extension point, and let it decide what to evaluate and
when.

Today this means **Langfuse's code-eval dispatcher** — verified to invoke a Lambda in our
account, our VPC, with our egress (§5). It is configuration, not code.

*We get:* filtering, sampling percentage, `JobTimeScope: NEW | EXISTING` backfill, retry,
and score persistence — all of it free and already built.

*We own:* only the evaluator body.

### Comparison

| | A — on top | B — into product |
|---|---|---|
| Latency | Real-time, pre-storage | Post-ingest, queued |
| Payload | **Full span data** | **Config-mapped projection** (`ExtractedVariable[]`, resolved from `mapping.selectedColumnId`) |
| Assembly | `groupbytrace` | The product's — trace + observation targets |
| Selection | Collector OTTL | Product UI/API — filters + sampling % |
| Backfill | **No** — stream only; replay a Kafka offset or reprocess the S3 archive | **Yes** — native |
| Score storage | We write back via score API | Automatic, immediately queryable |
| Coupling | None | Requires that product |
| Custom code | None | None |

The two rows that actually decide it:

**Payload.** The dispatcher hands the evaluator a projection defined by variable mapping,
not the trace. Any eval needing arbitrary access to span attributes, nested tool calls, or
data nobody thought to map is better served by Option A, which carries everything.

**Backfill.** Option A is stream-only. An eval shipped with a bug cannot be re-run over
last week without replaying a Kafka offset or reprocessing the archive. Option B does it
natively.

### Availability is a product-selection criterion

Option B only exists where a product offers a usable extension point:

| Product | Option B | How |
|---|---|---|
| **Langfuse** | **Yes** | Code-eval dispatcher → our Lambda. MIT core, works self-hosted. |
| **Laminar** | **Yes** | `signals`. Not in the OSS repo — available hosted or under licence. |
| **LangSmith** | **No** | Evaluators run in a constrained network and cannot reach our code. |

**Two different kinds of "no" here, and only one is real.** Laminar's `signals` living
outside the OSS repo is a *packaging* fact — hosted or licensed, the capability exists, and
we have already established that paying for capability is acceptable. LangSmith's is a
*capability* limit: no commercial arrangement changes it, which is why it was the original
blocker.

**Laminar's `signals` is architecturally the closest thing to "register a filter and get a
stream."** It evaluates on the ingest path rather than post-ingest, and it fires against
accumulated trace state without waiting for completion — the `matches_filters(&self, spans,
filters)` pattern in `db/trace.rs`, where `self` is the trace merged across all prior
batches and `spans` is the current one. That is a materially different trigger model from
Langfuse's queued, post-write dispatcher, and closer to what we asked for.

*Verification caveat:* the filter-evaluation half is in the OSS repo and was read directly.
The firing and event-production half (`signals/private/postprocess.rs`, `trigger.rs`) is
not, so its behaviour is inferred from the OSS-side integration points rather than
observed. Worth a trial before relying on the description.

Option A remains available regardless of which products we run, or whether we run any.

### Choosing

They compose — nothing prevents running both, and scores from either can land in one place
so the UI shows a consistent picture. A defensible split is Option A for real-time and
full-payload evals, Option B for anything needing backfill or where product-owned
scheduling earns its coupling.

**Option B is itself two different products with different trigger models**, and that
choice is worth making explicitly rather than defaulting to whichever sink we picked first:

| | Langfuse dispatcher | Laminar signals |
|---|---|---|
| Trigger point | Post-ingest, queued | On the ingest path |
| Completion | Waits for the target to exist | Fires against accumulated state, no wait |
| Backfill | Native (`JobTimeScope: EXISTING`) | Unverified |
| Licensing | MIT core, self-hosted | Hosted or licensed |
| Targets | trace, observation | trace-shaped; no session |

And the simplest position remains defensible: **Option A alone, with the archive as the
backfill path.** It costs one more piece of our own machinery and buys complete
independence from the sink decision. Worth deciding deliberately rather than defaulting to
both because both are available.

### The thread block — orthogonal to both options

Threads are not covered by Option A or Option B. This block is required either way.

`EvalTargetObject` is `TRACE | DATASET | EVENT | EXPERIMENT` — **no session target**;
`sessionId` is a filter field only. Threads are also absent from the Parquet export
(`traces | observations | scores | observations_v2`). And `groupbytrace` groups by trace,
not by session, so Option A does not reach them either. Nothing in the market covers this
in TypeScript.

Nothing signals a thread is "over" — no such event exists, because a user can always
return. Three triggers, combinable:

| Trigger | Mechanics | Role |
|---|---|---|
| Idle timeout | `now() - last_seen > window AND last_seen > last_swept` | Workhorse; durable score |
| App-emitted close | New conversation, navigation, session expiry | Best signal where we have it |
| Turn tick + supersede | Re-score each turn, newest wins | Sampled; live thread health |

The rollup shape, over a **contracted** trace view rather than raw spans — this is the
distinction that keeps it small. We maintain one derived table whose input is versioned,
not a span→trace→thread model:

```sql
SELECT session_id,
       groupUniqArray(trace_id)  AS trace_ids,
       count()                   AS trace_count,
       min(start_time)           AS first_seen,
       max(end_time)             AS last_seen,
       sum(total_tokens)         AS total_tokens,
       sum(total_cost)           AS total_cost
FROM <contracted traces view>
WHERE session_id != ''
GROUP BY session_id
```

The fuller version — deduplicating with `LIMIT 1 BY id` rather than `FINAL` to keep skip
indices usable, and the `minIf(..., > '1970-01-01')` guard for ClickHouse's epoch-fill on
left joins — is in `TRACING_DECISION_CONTEXT.md` §6.

---

## 7. Swap matrix

What has to change when a block is replaced:

| Swap | Changes | Does not change |
|---|---|---|
| Emit: LangSmith exporter → OpenInference | npm dep + SDK init per service | Collector config, sinks, storage, evals |
| Add / remove a sink | One exporter block | Services, other sinks, evals |
| Langfuse → Laminar as trace surface | Exporter block; eval trigger moves from dispatcher to direct sink | Emit, normalization, archive, evaluator code |
| Drop LangSmith entirely | Delete one exporter — **stage 2 only**; in stage 1 it also needs an emit-side change per service | Everything else |
| Add / drop the direct eval sink | One pipeline block in `service:` | Storage pipeline, services, evaluator code |
| Kafka → Kinesis → own OTLP receiver | One exporter block | Everything upstream and the evaluator |
| GenAI semconv version bump | `gen_ai_normalizer` config | Services, sinks |

The direct eval sink is what makes the third row cheap: with it, dropping Langfuse costs
the dispatcher's backfill and score storage, not the eval pipeline itself.

`gen_ai_normalizer` is the seam that makes the first row cheap. Without it, changing
instrumentation means rewriting storage schemas and every eval built on them.

---

## 8. Rollout

Carried over from the proxy proposal, which got this part right:

1. Stand up the Collector and the Langfuse sink in isolation. No services pointed at them.
   **Do not** configure the `otlp/langsmith` exporter yet.
2. **Stage 1.** Set `LANGSMITH_OTEL_ENABLED=true` + `OTEL_EXPORTER_OTLP_ENDPOINT` on **one**
   service. It keeps reaching LangSmith natively — emission is additive, so there is no
   dual-write hack and no data-loss window.
3. Run the **fidelity diff**: one deep multi-subagent deepagents run, captured natively in
   LangSmith and via OTel. Compare the trees. This is the gate — see §9.
4. Wire the Langfuse code-eval dispatcher to a trivial Lambda. Confirm end-to-end latency
   from trace landing to score queryable.
5. Build the thread rollup and sweep. Validate against real multi-turn conversations.
6. Cut remaining services over one at a time, config-only.
7. Bake in parallel against the existing bulk-export/DuckDB pipeline for a defined window;
   compare output.
8. Decommission bulk-export, parquet, and DuckDB only after parity is confirmed.
9. **Stage 2**, once every service is cut over: set `LANGSMITH_OTEL_ONLY=true` **and** add
   the `otlp/langsmith` exporter in the same change. LangSmith becomes a pure sink and the
   emit layer is free — swapping to OpenInference, or dropping LangSmith, is now config.

---

## 9. Open items

**Gating the design:**

- **Fidelity diff (step 3).** If LangSmith's OTel export flattens deepagents subagent
  nesting or drops run types, this whole path inherits that loss. The fallback is
  OpenInference instrumentation, which slots in by replacing only the emit arrow. This is
  the one question not answerable from first principles.
- **Thread attribute.** Everything in §6 assumes a session/thread id survives into span
  attributes. Which key it lands under is unverified — the `transform` processor is where
  it gets normalized. If it does not come through, set it explicitly in-app, which is
  arguably correct anyway since we own the thread concept.

**Needs testing:**

- `gen_ai_normalizer` coverage against our actual span shapes.
- **`groupbytrace` `wait_duration` against real deepagents runs.** Long agent turns with
  slow tool calls may exceed the window and release incomplete traces to the eval sink.
  Measure p99 trace duration first and set the window above it; watch memory, since
  `num_traces` × average trace size is held in RAM.
- Collector throughput and queue sizing at production span volume, with both pipelines
  running — the eval pipeline doubles processing on selected traffic.
- Langfuse ingest at our rate; and whether its sessions API holds up as a query.
- Whether the `LANGSMITH_OTEL_ENABLED` JS SDK floor differs from the Python guidance
  (0.4.25+) found in docs.

**Deferred:**

- Laminar as a third sink for a versioned SQL contract over assembled traces plus its
  MCP SQL surface. Attractive on contract quality (§2) and agent access; held back by
  thread modelling and vendor size.
- Tail sampling in the Collector, once volume justifies it.
- Tiering the S3 archive to Iceberg/Parquet for long-retention analytics.
