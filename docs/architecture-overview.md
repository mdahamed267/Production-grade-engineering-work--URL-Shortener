# Architecture Overview

This repository contains two things that are deliberately kept separate:

1. **The product**: a URL shortener REST API (`com.mdahamed.urlshortener`).
2. **The orchestration engine**: a Kafka choreography-based agentic SDLC
   pipeline (`com.mdahamed.saga`) that models how the product above would be
   built/changed through an agentic, governed workflow. Both live in one
   Spring Boot deployable for simplicity, but neither package depends on the
   other's internals.

## Why choreography, not orchestration-with-a-coordinator

A sibling implementation of this same assignment used event-driven
microservices with a degree of central coordination deciding "what runs
next." This implementation is deliberately different: **there is no
component anywhere that decides sequencing.** Every stage is an independent
Spring `@Component` that:

- consumes one or more Kafka topics representing "an upstream thing
  finished,"
- does its own work,
- checks its own entry gate,
- evaluates guardrails,
- and publishes its own topic representing "this thing finished" (or
  failed, or needs approval, or was rolled back).

Sequencing emerges entirely from **which topics each stage subscribes to
and publishes to** - the topic wiring itself IS the dependency graph. There
is no `OrchestratorService`, no workflow engine, no central state machine.
Delete any one stage component and the rest of the system doesn't notice
until an event it was waiting for never arrives - which is the honest
failure mode of a real choreography, and is exactly why safe-stop, audit
logging and the metrics endpoint exist: to make that failure mode visible
without a coordinator to ask "what's stuck?"

## Component map

```
com.mdahamed.urlshortener/          <- the product
  entity/        ShortUrl, ClickEvent, IdempotencyRecord
  repository/    Spring Data JPA repositories
  service/       ShortUrlService, Base62Encoder
  analytics/     ClickAnalyticsService (async click recording)
  ratelimit/     TokenBucket, RateLimiterService, RateLimitInterceptor
  controller/    ShortUrlController, RedirectController
  config/        CacheConfig, AsyncConfig, WebConfig

com.mdahamed.saga/                  <- the orchestration engine
  event/         StageEvent envelope, SagaTopics (the topology), StageNames
  stage/         one class per SDLC stage + shared runtime support
  audit/         SagaInstance, StageExecution, AuditLogEntry + repositories
  approval/      ApprovalCheckpoint + ApprovalService (human checkpoint)
  guardrail/     GuardrailService (policy checks before any exit-gate publish)
  metrics/       MetricsService (reliability metrics from the audit log)
  lifecycle/     SagaLifecycleService (start / re-plan / safe-stop)
  controller/    REST layer to start runs, approve, query status/audit/metrics
  config/        SagaTopologyConfig (declares every Kafka topic up front)
```

## The choreography topology (the dependency graph)

```mermaid
flowchart TD
    START([POST /saga/start]) --> SS[saga.started]
    SS --> RA[RequirementsAnalysisStage]
    RA -->|stage.requirements-analysis.completed| DS[DesignStage]
    DS -->|stage.design.completed| IMPL[ImplementationStage]
    DS -->|stage.design.completed| TG[TestGenerationStage]
    IMPL -->|stage.implementation.completed| AGG[IntegrationAggregatorStage]
    TG -->|stage.test-generation.completed| AGG
    AGG -->|stage.integration.ready| TS[TestingStage]
    TS -->|stage.testing.completed| DOC[DocumentationStage]
    DOC -->|stage.documentation.completed| RR[ReleaseReadinessStage]
    RR -->|stage.release-readiness.awaiting-approval| APPROVAL{{Human approval\nPOST /saga/id/approve}}
    APPROVAL -->|stage.release-readiness.approved| RR
    RR -->|saga.completed| DONE([Saga complete])

    IMPL -.->|exhausts retries: implementation.failed +\ndesign.rollback-requested| DS
    TS -.->|exhausts retries: testing.failed +\nimplementation.rollback-requested| IMPL

    RC[POST /saga/id/requirements-changed] -.->|saga.requirements-changed,\nrevision+1| RA
```

`DesignStage` fans out to `ImplementationStage` and `TestGenerationStage` -
both subscribe to `stage.design.completed` under **different consumer
groups**, so both receive every event independently (Kafka fan-out via
distinct group ids on the same topic). `IntegrationAggregatorStage` is the
synchronization barrier: it listens to both branches' completion topics and
only publishes `stage.integration.ready` once both are observed COMPLETED
for that saga+revision (checked against the `stage_executions` table, not
in-memory state, so the barrier survives a restart).

Every topic name and stage class is listed in
`com.mdahamed.saga.event.SagaTopics` with the graph documented in its
Javadoc as the single source of truth for the wiring.

## Control flow for one saga run

1. `POST /api/v1/saga/start` creates a `saga_instances` row (the lineage
   source of truth) and publishes `saga.started`. The lifecycle service
   does nothing else - it has no opinion about what happens next.
2. Each stage consumer wakes up on its subscribed topic(s), checks its
   **entry gate** (is this a genuine upstream success? has this
   saga/stage/revision already been processed? is safe-stop set?),
   evaluates **guardrails**, does its (simulated) work with **bounded local
   retry**, updates `stage_executions`, and publishes its own **exit
   gate** event.
3. `ReleaseReadinessStage` is the **human approval checkpoint**: it opens
   an `approval_checkpoints` row and publishes an "awaiting approval" event,
   then genuinely stops. Nothing times it out or polls it forward.
   `POST /api/v1/saga/{id}/approve` is the only way execution resumes -
   that call publishes `stage.release-readiness.approved`, which
   `ReleaseReadinessStage`'s second listener consumes (re-validating the
   approval against the database, not trusting the event payload alone)
   before publishing `saga.completed`.
4. If `ImplementationStage` or `TestingStage` exhaust their local retries,
   they publish a **compensating rollback event** back upstream
   (`design.rollback-requested`, `implementation.rollback-requested`)
   which the target stage consumes to mark itself `ROLLED_BACK`. The saga
   then sits `FAILED` until a human either abandons it or triggers
   `requirements-changed` re-planning.

## Requirement #4 sub-requirements, mapped to code

| Sub-requirement | Mechanism |
|---|---|
| Explicit dependency graph | `SagaTopics` topic wiring (Javadoc'd graph); Mermaid diagram above |
| Entry/exit gates | Every stage's `process()` checks safe-stop + revision/idempotency before acting (entry gate), and publishes a distinct `StageEventType` (exit gate) |
| Sequential + parallel paths with sync | Requirements->Design is sequential; Design fans out to Implementation + TestGeneration in parallel; `IntegrationAggregatorStage` is the join/barrier |
| Cross-stage context / decision lineage | `saga_instances.context` (JSON, merged by every stage) + `audit_log` (full payload/headers per event) |
| Human approval checkpoints | `ReleaseReadinessStage` + `ApprovalService` + `approval_checkpoints` table |
| Bounded retries / fallback / rollback / safe-stop | `StageRuntimeSupport.withRetry` (local, backed-off, audited); compensating rollback events; `saga_instances.safe_stop` checked by every stage before acting |
| Policy guardrails | `GuardrailService` (no-secrets, no-unacknowledged-destructive-change), invoked by every stage before it publishes success |
| Audit-grade observability | `audit_log` table (full payload + headers), queryable via `GET /saga/{id}/audit-trail` and `GET /saga/audit-log` |
| Reliability metrics | `MetricsService` computes success rate, retry/rollback frequency, MTTR, end-to-end latency from `audit_log`/`stage_executions`; also mirrored as Micrometer counters/timers |
| Dynamic re-planning | `POST /saga/{id}/requirements-changed` bumps `context.revision` and republishes through the same topics - no restart |

## Requirement #1-#8 mapped to named mechanisms (whole assignment)

| # | Requirement | Where |
|---|---|---|
| 1 | Requirement Understanding | `RequirementsAnalysisStage.analyze()` flags ambiguity markers (tbd, maybe, ...) into `context.ambiguityFlags`; see `docs/scenarios.md` ambiguous scenario |
| 2 | Task Decomposition | The 8-stage topology itself; each stage's Javadoc explains its dependency |
| 3 | Codebase Reasoning (Brownfield) | `DesignStage.designFrom()` derives `impactedModules`; `docs/scenarios.md` brownfield scenario |
| 4 | Workflow Orchestration | This document, `com.mdahamed.saga.*` in full |
| 5 | Engineering Output Generation | `com.mdahamed.urlshortener.*` (the actual product), tests, this doc set |
| 6 | Validation and Risk Control | `GuardrailService`, `docs/testing-and-tradeoffs.md` |
| 7 | Controlled Autonomy | Bounded retries + guardrails + the human approval checkpoint are the "controlled" part; stages otherwise execute autonomously |
| 8 | Final Engineering Summary | `docs/final-engineering-summary.md` |

## Key design decisions

- **Postgres in production, H2 in tests.** Real Postgres via Docker Compose
  for a faithful demo of the sequence-based short code generation and
  Flyway migrations; H2 for fast, hermetic unit/integration tests (schema
  generated by Hibernate from the entities rather than the Flyway scripts,
  since Flyway migrations are Postgres-flavored SQL).
- **Caffeine for the redirect cache**, not Redis: this is a single-instance
  prototype; cache-aside with Caffeine is simplest and sufficient. Documented
  as a trade-off (not distributed) in `docs/testing-and-tradeoffs.md`.
- **In-memory token-bucket rate limiting**, not Redis-backed: same
  single-instance trade-off, same justification.
- **A uniform `StageEvent` envelope** for every topic (not one schema per
  topic) so a single Kafka `JsonDeserializer` configuration works
  everywhere, and so the audit log's shape is uniform regardless of which
  stage produced a row.
- **`saga_id` keys every Kafka record** so all events for one saga land on
  the same partition and are strictly ordered relative to each other.
- **No Zookeeper.** Kafka runs in KRaft mode (single node, combined
  broker+controller roles) via the official `apache/kafka` image.
