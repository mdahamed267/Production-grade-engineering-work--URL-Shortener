# Final Engineering Summary

## Plan and rationale

The brief asked for two things bundled together: a real URL shortener, and
a demonstration of an agentic orchestration model used to build/change it.
I kept them as two independent packages in one deployable
(`com.mdahamed.urlshortener`, `com.mdahamed.saga`) so each could be judged
on its own terms - the product for correctness and completeness against
the shortener feature list, the orchestration engine for how faithfully it
demonstrates the eight core requirements without leaning on a central
coordinator.

The build order was: scaffold -> shortener core -> Kafka choreography
engine -> REST layer -> tests -> live docker-compose verification -> docs.
Tests and live verification are treated as two different, both-mandatory
steps: `mvn test` runs against embedded H2 and embedded Kafka (fast,
hermetic, catches most logic bugs), but several real bugs in this build
only surfaced once the system ran against a genuine multi-container Kafka
broker and Postgres instance - documented below and in
`docs/testing-and-tradeoffs.md`.

## Artifacts produced

- Working Spring Boot application (`com.mdahamed.urlshortener` +
  `com.mdahamed.saga`), runnable via `docker-compose up`.
- Flyway migrations (`V1`-`V3`) as the schema source of truth.
- 27 automated tests (unit + Mockito + full-stack MockMvc/embedded-Kafka
  integration), all green.
- Four docs (`architecture-overview.md`, `scenarios.md`,
  `testing-and-tradeoffs.md`, this file) plus the top-level `README.md`
  with real captured curl request/response pairs for every endpoint.
- Git history with incremental, logically-scoped commits (scaffold, core
  product, orchestration engine, docker infra, tests + bugfixes,
  re-planning fix, docs) rather than one squashed commit.

## Risks identified and how they're mitigated

| Risk | Mitigation |
|---|---|
| A stage publishes a "success" event for work that violates policy (secrets, unacknowledged destructive change) | `GuardrailService`, invoked by every stage before its exit-gate publish; a live-tested example blocks an unacknowledged destructive-change saga at `implementation` |
| A stage keeps failing forever, consuming resources in a retry loop | Bounded local retry (`MAX_ATTEMPTS = 3`) with linear backoff, then a `FAILED` terminal state - no infinite retry |
| A saga needs to be halted mid-flight (bad deploy, compliance hold, etc.) | Persisted `safe_stop` flag on `saga_instances`, checked by every stage before it does any work; live-verified to block a subsequent re-plan attempt |
| An in-flight failure leaves the system in an inconsistent state (implementation done, design assumptions now wrong) | Compensating rollback events (`design.rollback-requested`, `implementation.rollback-requested`), consumed by the upstream stage to mark itself `ROLLED_BACK`; live-verified via a manually published Kafka message |
| Nobody can tell what happened after the fact in a coordinator-less system | `audit_log` table capturing full payload + headers for every event, queryable per-saga or globally via REST |
| A human needs final say before anything ships | `ReleaseReadinessStage` genuinely pauses on an approval checkpoint; nothing times it out or auto-approves |
| An upstream requirement changes after downstream work already happened | `requirements-changed` re-planning, bumping a per-stage-tracked revision counter and re-cascading through the same topics rather than restarting |
| Duplicate/out-of-order Kafka delivery (at-least-once semantics) | Every stage's entry gate checks `alreadyCompletedForRevision` before doing work; live-verified this makes the system correct even when `IntegrationAggregatorStage` genuinely double-published (see known limitation below) |
| Rate limiting / cache are single-instance-only | Documented trade-off in `docs/testing-and-tradeoffs.md`; acceptable at prototype scope, called out explicitly rather than silently ignored |

## Validation performed

- `mvn test`: 27/27 passing (unit, Mockito, and full embedded-Kafka
  integration tests).
- Live `docker-compose up` against real Kafka (KRaft) + Postgres, with
  every REST endpoint curl-tested and the actual request/response pairs
  captured into the README - not hypothetical examples.
- A deliberately-broken input (`destructiveChange: true`, no
  acknowledgement) verified to correctly halt the choreography rather than
  silently proceed.
- A manually-published Kafka message verified the compensating-rollback
  consumer path works against the real broker, not just in a mocked test.
- Safe-stop verified to block a subsequent re-plan attempt on a live saga.
- Rate limiting verified to return 429 after exhausting the token bucket
  (65 rapid requests against a 60-capacity bucket).

## Assumptions

- "Bulk import URLs" and similar feature requirements described in the
  saga scenarios are illustrative inputs to the orchestration engine, not
  a feature actually implemented in the shortener product itself (the
  brief's greenfield/brownfield/ambiguous scenarios ask for orchestration
  behavior to be demonstrated, not for every example feature to exist in
  the product).
- A single-instance deployment is acceptable for this prototype; the
  documented trade-offs (in-memory rate limiting, Caffeine cache) would
  need revisiting for a multi-instance production deployment.
- The saga engine's "work" per stage is simulated/deterministic rather
  than backed by a real LLM call, per the assignment's framing of this as
  a demonstration of the orchestration model (requirement #4) rather than
  a request to wire up an actual coding agent.

## Limitations

See `docs/testing-and-tradeoffs.md` for the full list, including:
process-local rate limiting/caching, simulated stage work, a benign
double-publish race at the `IntegrationAggregatorStage` synchronization
barrier (mitigated by downstream idempotency, not eliminated), no
dead-letter queue for exhausted-retry failures, and in-application (not
SQL-side) computation of MTTR/latency metrics.

## Differentiator vs. the sibling submission

A prior submission of this same assignment used event-driven
microservices with a degree of central coordination deciding what runs
next. This implementation has **zero** central coordinator: every
sequencing decision - including the parallel fan-out/join at
implementation+test-generation, the human approval pause, and dynamic
re-planning - emerges from Kafka topic wiring alone. `docs/architecture-overview.md`
documents this distinction and the full topology explicitly.
