# Testing Approach, Limitations, and Trade-offs

## Testing approach

Three layers, all run via `mvn test`:

1. **Pure unit tests** (`Base62EncoderTest`, `GuardrailServiceTest`) - no
   Spring context, fast, deterministic.
2. **Mockito-based service tests** (`ShortUrlServiceTest`) - exercises the
   short-code generation / idempotency-replay / alias-collision logic
   against mocked repositories, without a database.
3. **Full-stack integration tests** (`ShortUrlApiIntegrationTest`,
   `SagaChoreographyIntegrationTest`) - real Spring context, real H2
   database (schema generated from the JPA entities), real embedded Kafka
   broker, driven through MockMvc exactly like a live client would. These
   are the tests that actually catch choreography wiring bugs: a wrong
   topic name, a consumer-group collision, or a serialization mismatch
   between producer and consumer would show up as "the saga never reaches
   AWAITING_APPROVAL" in `SagaChoreographyIntegrationTest`, not as a clean
   failure in an isolated unit test of one consumer.

Beyond `mvn test`, the whole stack was brought up via `docker-compose up`
against a real (non-embedded) Kafka broker and Postgres, and every REST
endpoint was curl-tested live - see the README's API reference section for
the actual captured request/response pairs. This step caught real issues
that the embedded-Kafka test suite did not, because embedded Kafka
sidesteps some of Docker networking / real broker startup timing that a
genuine multi-container deployment exposes.

### Bugs the process caught (kept here for the record, also noted at the
relevant commit)

- A JPQL bulk-update comparing `CURRENT_TIMESTAMP` against an `Instant`
  column failed Hibernate 6 validation - only surfaced when Spring tried to
  build the repository bean, i.e. at context-startup time, not at query
  time.
- Guardrail evaluation was initially checking each stage's own incremental
  output rather than the full accumulated saga context, so a
  `destructiveChange` flag set at saga start was invisible by the time
  `ImplementationStage` checked it three stages later. Only the live
  choreography test (not a unit test of `GuardrailService` in isolation)
  caught this, because the bug was in how a stage assembled `GuardrailService`'s
  input, not in `GuardrailService` itself.
- `IntegrationAggregatorStage`'s two listeners run on independent consumer
  threads (different topics, same consumer group name, but each
  `@KafkaListener` method gets its own container) and can race to create
  the same `stage_executions` row. Only visible under real concurrent
  message delivery, not in a single-threaded unit test.
- The redirect route's regex required a 3-64 character short code, but
  `Base62(id)` is a single character for sequence values 0-61 - the first
  62 short URLs ever created in a fresh database would 404 on redirect.
  Caught by the integration test, would have been very easy to miss in
  isolated unit tests that stub the short code.

## Known limitations (found during live docker-compose testing)

- **`IntegrationAggregatorStage` can publish `integration.ready` twice for
  the same saga+revision.** Its two listeners (implementation-completed,
  test-generation-completed) both call `beginAttempt` (race-safe - only one
  `stage_executions` row is ever created, per the earlier fix) but nothing
  currently stops BOTH listener invocations from independently deciding
  "both branches are done" and each publishing `integration.ready` if they
  interleave within the same few milliseconds. Observed live: two
  `integration-aggregator` COMPLETED rows in one saga's audit trail.
  **This does not cause double work** - `TestingStage`'s own entry gate
  (`alreadyCompletedForRevision`) makes it idempotent, and the live test
  run showed exactly one `testing` COMPLETED audit row despite the
  duplicate upstream publish. Documented here rather than fixed with a
  conditional atomic status transition, because it's a genuine, useful
  illustration of why every stage in a choreography must be idempotent
  under at-least-once delivery - correctness here comes from the consumer
  being safe to invoke twice, not from the publisher being exactly-once.

## Known limitations

- **Rate limiting and the redirect cache are process-local**, not
  distributed (in-memory token buckets, Caffeine). On a multi-instance
  deployment, the effective rate limit becomes `perInstanceLimit *
  instanceCount`, and a deactivated URL evicted from one instance's cache
  may still redirect briefly from another instance's stale cache entry
  until its TTL expires (5 minutes, configured in `application.yml`). A
  production hardening step would move both to Redis.
- **Simulated stage work.** The saga engine's stages do not actually
  invoke an LLM or write real code changes - `RequirementsAnalysisStage`,
  `DesignStage`, etc. produce structured, deterministic "work product"
  (ambiguity flags, impacted modules, test case lists) that stands in for
  what an agentic worker would produce. The orchestration mechanics
  (topology, gates, retries, rollback, approval, audit, metrics,
  re-planning) are real and fully functional; the "thinking" inside each
  stage is intentionally simple so the orchestration itself is the thing
  under test, per the assignment's focus on requirement #4.
- **MTTR and latency metrics are computed over the full audit_log/
  saga_instances tables** in application code (Java streams), not via SQL
  aggregates. Fine at prototype scale; would need to move to
  database-side aggregation (or a proper time-series store) before this
  could handle a high-volume audit log.
- **No dead-letter topic.** A stage that keeps failing after its local
  retries publishes a FAILED/rollback event and stops; there is no DLQ
  consumer replaying failed messages later. The saga sits `FAILED` until a
  human intervenes via `requirements-changed` (re-planning) - this was a
  deliberate scope decision given the assignment's emphasis on
  human-in-the-loop control rather than fully automated recovery.
- **Kafka topics use `partitions(3)`** even though every record is keyed
  by `sagaId` (so ordering per-saga is guaranteed regardless of partition
  count). Three partitions was chosen to demonstrate the topology handles
  partitioned topics correctly, not because throughput at prototype scale
  requires it.
- **Idempotency-Key storage has no TTL/cleanup.** `idempotency_records`
  grows unbounded; a production version would expire keys after some
  window (e.g. 24h) via a scheduled cleanup job.

## Trade-offs and why

| Decision | Alternative considered | Why this way |
|---|---|---|
| Postgres (prod) / H2 (test) | Postgres everywhere including tests | H2 tests run in seconds with no Docker dependency; Flyway's Postgres-specific SQL wouldn't need to be H2-compatible |
| Caffeine cache-aside | Redis | Single-instance prototype; Redis adds a service to operate for no benefit at this scale |
| In-memory token-bucket rate limit | Redis + Bucket4j | Same reasoning; documented as a scaling limitation |
| Single Spring Boot deployable for both product and saga engine | Two separate Maven modules/services | Simpler to build, test and run for a take-home; the two packages don't share code and could be split into modules with a `pom.xml` change alone, no code changes |
| KRaft Kafka (no Zookeeper) | Zookeeper-based Kafka | KRaft is the modern, simpler, officially recommended mode; one fewer container to operate |
| JPQL bulk `@Modifying` queries for click-count increment and short-code assignment | Load entity, mutate, save | Avoids dirty-checking/flush-timing ambiguity entirely (see the short-code assignment bug above) and is atomic under concurrency without an explicit lock |
| Uniform `StageEvent` envelope for all topics | Per-topic event schemas | One `JsonDeserializer` configuration for every consumer; simpler audit log shape; the trade-off is a slightly generic `Map<String,Object> context` field instead of typed payloads per stage |
