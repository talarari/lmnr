# AI Tracing Platform — Requirements

Statement of need only. No solutions, no vendor names, no implementation guidance.
Companion document: `TRACING_DECISION_CONTEXT.md`.

## Scope

**AI tracing only.** Agents, LLM calls, tool calls. This is not a general-purpose
APM or distributed-tracing requirement, and a general trace backend adapted for AI
does not satisfy it. Service-level tracing for the rest of the platform is out of
scope here and solved separately.

## 0. The requirement underneath the others

**Well-modelled trace data in a SQL store we own and can query arbitrarily.**

Most of what follows falls out of this. Given assembled traces and threads as real
rows in a database we control, we can write the queries, build the eval pipeline,
and serve our coding agents ourselves. Where a product does this for us, good.
Where it does not, we need the substrate to do it ourselves.

## 1. Data model

Three levels, each a first-class queryable entity:

| Level | Definition |
|---|---|
| **Span** | A single LLM call or tool call |
| **Trace** | A single agent turn — many spans |
| **Thread / Session** | All turns in one user's conversation with an agent |

**Getting any of these must not require reconstructing them from flat runs or spans.**
The stored schema must be higher-level than a raw span log. Assembly, hierarchy, and
grouping belong upstream of us — or, failing that, must be cheap and unambiguous to
materialise once.

## 2. Query access

- Rich query at every level — filter, aggregate, group, join. **Not** lookup-by-id.
- **High-scale reads.** Read throughput must not be capped by SDK or API rate limits.
- Query volume must not be a billable or throttled dimension.
- SQL, or something equivalently expressive. A constrained JSON metrics DSL with
  row caps and forbidden grouping dimensions does not qualify.

## 3. Cost model

- Pay for **storage and infrastructure**, not per trace, span, or event.
- Paying for capability, support, or governance is acceptable.
- Paying per unit of ingested or queried volume is not.

## 4. Online evaluation

- **We must be able to run our own code.** Both generic evaluators applied across
  all consumers and bespoke per-surface ones. An evaluator sandbox that cannot
  reach our own services or infrastructure is a hard blocker, not an inconvenience.
- Evaluation must be possible **per trace and per thread**.
- Continuous access to the production stream, filtered.
- Preferred delivery, in order: registered filter → stream; push carrying the
  **data** (an id-only payload forces a fetch-back per event and does not hold at
  our volume); windowed fetch, if the window is genuinely easy to express.
- We do not want to orchestrate interval polling as the primary mechanism. Querying
  our own datastore on a watermark is acceptable and is not the same thing.

**In-product online evals are a bonus, not the requirement.** Useful, but tend to be
click-ops and constrained. Both is better than either.

## 5. Coding-agent access

Claude Code and similar agents must be able to research traces directly — fast, at
sufficient volume, and **targeted to the specific question**, so they can investigate
quality and cost issues efficiently. Broad dumps are not useful; by-id lookups are
not sufficient.

## 6. Offline evaluation

Bonus only. Commodity. We run offline evals in our own CI against our own datasets.
A platform's value here is reporting and visualising results, not running them.

## 7. Stack constraints

- **TypeScript throughout.** Python-only SDKs, metrics, or evaluator runtimes are a
  material cost, not a detail.
- Agent framework is **deepagents / LangGraph**.
- Current instrumentation is **LangSmith-native, not OpenTelemetry**.

## 8. Operational and strategic

- **Self-hosting must be possible** — not gated behind a bespoke enterprise contract
  as the only path.
- **Single choke point for fan-out.** Sending traffic to an additional destination,
  or trialling a new product, must not require re-instrumenting services.
- **No premature abstraction.** Being agnostic across providers costs access to the
  features providers actually offer. Where a real standard exists, use it. Where one
  does not, committing to a specific well-established provider is acceptable and
  preferred over a lowest-common-denominator layer.
- Portability matters most at the **data layer**. Owning the data in an open,
  queryable form is worth more than the ability to re-point instrumentation.

## Success criteria

1. A multi-turn conversation can be retrieved as a **thread row with aggregates**,
   not a span list to reassemble.
2. Analytical queries across all traces run without a rate limit or per-query meter.
3. Our own eval code runs against production traces and threads, on our
   infrastructure, with our network access.
4. Our eval pipeline receives filtered production data continuously, without a
   polling loop against a vendor API as the primary mechanism.
5. A coding agent answers "what is our most expensive agent pattern this week" in
   one targeted query.
6. Volume growth changes the infrastructure bill, not a per-unit invoice.
7. Adding a second destination is a configuration change.
