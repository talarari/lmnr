# AI Tracing Platform — Requirements

Statement of need only. No solutions, no vendor names, no implementation guidance.

## Scope

**AI tracing only.** Agents, LLM calls, tool calls. This is not a general-purpose
APM or distributed-tracing requirement, and a general trace backend adapted for AI
does not satisfy it. Service-level tracing for the rest of the platform is out of
scope here and solved separately.

## 1. Data model

The platform must expose three levels as first-class, queryable entities:

| Level | Definition |
|---|---|
| **Span** | A single LLM call or tool call |
| **Trace** | A single agent turn — many spans |
| **Thread / Session** | All turns in one user's conversation with an agent |

**Getting any of these must not require reconstructing them from flat spans.**
The stored schema must be higher-level than a raw span log. Assembly, hierarchy,
and grouping are the platform's job, not the consumer's.

## 2. Query access

- Rich query at every level — filter, aggregate, slice. **Not** lookup-by-id.
- **High-scale reads.** Read throughput must not be capped by SDK or API rate limits.
- Query volume must not be a billable or throttled dimension.

## 3. Cost model

- Pay for **storage and infrastructure**, not per trace, span, or event.
- Paying for capability, support, or governance is acceptable.
- Paying per unit of ingested or queried volume is not.

## 4. Online evaluation

The primary requirement. Our own online-eval pipeline needs continuous access to
the trace stream, filtered.

Acceptable delivery shapes, in order of preference:

1. Register a filter/query and receive a stream of matching data.
2. A push mechanism carrying the **data** — a payload with only an id forces a
   fetch-back per event, which does not hold at our volume.
3. Interval-based windowed fetch, if the window is genuinely easy to express and
   consume.

Explicitly not wanted: orchestrating our own interval polling as the primary
mechanism.

**In-product online evals are an important bonus, not the requirement.** They are
useful but tend to be click-ops and constrained. Given queryable traces at scale,
our own pipeline is straightforward and far more flexible. Both is better than
either.

## 5. Coding-agent access

Claude Code and similar agents must be able to research traces directly —
fast, at sufficient volume, and **targeted to the specific question** so the agent
can investigate quality and cost issues efficiently. Broad dumps are not useful;
neither are narrow by-id lookups.

## 6. Offline evaluation

Bonus only. Commodity. We run offline evals in our own CI against our own
datasets. A platform's value here is reporting and visualising results, not
running them.

## 7. Stack constraints

- **TypeScript throughout.** Python-only SDKs, metrics, or evaluator runtimes are
  a material cost, not a detail.
- Current agent framework is **deepagents / LangGraph**.
- Current instrumentation is **LangSmith-native, not OpenTelemetry.** There is no
  standard span stream today.

## 8. Operational and strategic

- **Self-hosting must be possible** — not gated behind a bespoke enterprise
  contract as the only path.
- **Single choke point for fan-out.** Ability to send traffic to an additional
  destination and trial a new product without re-instrumenting services.
- **No premature abstraction.** Being agnostic across providers costs access to
  the features providers actually offer. Where a real standard exists, use it.
  Where one does not, committing to a specific well-established provider is
  acceptable and preferred over a lowest-common-denominator layer.

## Success criteria

A candidate satisfies these requirements if:

1. A multi-turn agent conversation can be retrieved as a **thread object with
   aggregates**, not a span list to be reassembled.
2. Analytical queries across all traces run without hitting a rate limit or a
   per-query billing meter.
3. Our eval pipeline receives filtered production data continuously, without us
   operating a polling loop as the primary mechanism.
4. A coding agent can answer "what is our most expensive agent pattern this week"
   in one targeted query.
5. Trace volume growth changes the infrastructure bill, not a per-unit invoice.
6. Adding a second destination is a configuration change, not a re-instrumentation.
