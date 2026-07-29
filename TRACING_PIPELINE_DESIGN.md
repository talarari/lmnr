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
| 7 | Eval scheduling | Langfuse code-eval dispatcher | MIT | No — config |
| 8 | Eval execution | Your Lambda / service | — | **Yes — your logic** |
| 9 | Thread rollup + sweep | SQL + small worker | — | **Yes — ~100 lines** |
| 10 | Score write-back | Langfuse score API | MIT | No |

Two custom blocks. Block 8 is our evaluation logic, which is inherently ours. Block 9 is
the only piece with no off-the-shelf equivalent anywhere — see §6.

---

## 4. Pipeline

```
LangChain / deepagents
  └─ LANGSMITH_OTEL_ENABLED=true ─── OTLP ──┐
     (later: OpenInference instrumentation) │
     (or: AI SDK v7 native telemetry)       │
                                            ▼
                    ┌──────── OTel Collector (gateway) ────────┐
                    │  otlp → gen_ai_normalizer → transform    │
                    │       → batch  [file_storage queue]      │
                    └──────────────────┬───────────────────────┘
                                       │ fan out
        ┌──────────────────┬───────────┴────────┬──────────────────┐
        ▼                  ▼                    ▼                  ▼
   LangSmith          Langfuse               S3 (raw OTLP)   [optional sink]
   (OTLP ingest)      (OTLP ingest)          archive         e.g. Laminar
   UI, deepagents     traces + code-eval     strongest        _v0 SQL contract
   rendering          dispatcher             contract         + MCP SQL
                            │
                            ├─→ code-eval dispatcher ─→ YOUR Lambda ─→ scores back
                            │   (trace + observation targets)
                            └─→ Parquet export / Public API ─→ analytics

   thread sweep worker ──────────────────────────────→ YOUR Lambda ─→ scores back
   (the one custom block)
```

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
  otlp/langsmith:
    endpoint: https://api.smith.langchain.com/otel
    headers: { x-api-key: ${LANGSMITH_API_KEY} }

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
    traces:
      receivers: [otlp]
      processors: [memory_limiter, gen_ai_normalizer, transform, batch]
      exporters: [otlp/langsmith, otlphttp/langfuse, awss3]
```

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

## 6. Eval triggering — three sources, matched to what they cover

| Source | Covers | Custom code | Use for |
|---|---|---|---|
| **Langfuse code-eval dispatcher** | trace, observation | None — config | The default. Filters, sampling, `JobTimeScope NEW\|EXISTING`, retry, and score storage all come free. |
| **Collector filter branch** | span, real-time | None — config | Cheap always-on checks where sub-second latency matters (PII, moderation). |
| **Thread sweep** | thread | ~100 lines | Threads only. No product covers this. |

**The Lego argument:** Langfuse's dispatcher already implements filtering, sampling
percentage, historical backfill, retry, and score persistence. Rebuilding that in a bespoke
pipeline is precisely the non-Lego move. Use it for its two targets and write only what it
does not cover.

Same evaluator codebase behind all three — one Lambda, three trigger sources.

### The thread block

`EvalTargetObject` is `TRACE | DATASET | EVENT | EXPERIMENT` — **no session target**;
`sessionId` is a filter field only. Threads are also absent from the Parquet export
(`traces | observations | scores | observations_v2`). Nothing in the market covers this in
TypeScript.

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
| Langfuse → Laminar as trace surface | Exporter block; eval trigger moves from dispatcher to sweep | Emit, normalization, archive, evaluator code |
| Drop LangSmith entirely | Delete one exporter | Everything else |
| GenAI semconv version bump | `gen_ai_normalizer` config | Services, sinks |

`gen_ai_normalizer` is the seam that makes the first row cheap. Without it, changing
instrumentation means rewriting storage schemas and every eval built on them.

---

## 8. Rollout

Carried over from the proxy proposal, which got this part right:

1. Stand up the Collector and the Langfuse sink in isolation. No services pointed at them.
2. Enable `LANGSMITH_OTEL_ENABLED=true` on **one** service. It keeps reaching LangSmith
   normally — emission is additive, so there is no dual-write hack and no data-loss window.
3. Run the **fidelity diff**: one deep multi-subagent deepagents run, captured natively in
   LangSmith and via OTel. Compare the trees. This is the gate — see §9.
4. Wire the Langfuse code-eval dispatcher to a trivial Lambda. Confirm end-to-end latency
   from trace landing to score queryable.
5. Build the thread rollup and sweep. Validate against real multi-turn conversations.
6. Cut remaining services over one at a time, config-only.
7. Bake in parallel against the existing bulk-export/DuckDB pipeline for a defined window;
   compare output.
8. Decommission bulk-export, parquet, and DuckDB only after parity is confirmed.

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
- Collector throughput and queue sizing at production span volume.
- Langfuse ingest at our rate; and whether its sessions API holds up as a query.
- Whether the `LANGSMITH_OTEL_ENABLED` JS SDK floor differs from the Python guidance
  (0.4.25+) found in docs.

**Deferred:**

- Laminar as a third sink for a versioned SQL contract over assembled traces plus its
  MCP SQL surface. Attractive on contract quality (§2) and agent access; held back by
  thread modelling and vendor size.
- Tail sampling in the Collector, once volume justifies it.
- Tiering the S3 archive to Iceberg/Parquet for long-retention analytics.
