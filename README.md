# URL Shortener + Kafka Choreography SDLC Orchestration Engine

Two things live in this one Spring Boot application:

1. **A real URL shortener REST API** (`com.mdahamed.urlshortener`) - create
   short URLs, redirect, click analytics, idempotent creates, rate
   limiting, caching.
2. **An agentic SDLC orchestration engine** (`com.mdahamed.saga`) built as
   a **pure Kafka choreography** - eight independent stage
   consumer/producer components wired together entirely through topic
   subscriptions, with no central coordinator deciding what runs next.

See `docs/architecture-overview.md` for the full component map and topology
diagram, `docs/scenarios.md` for three worked examples (greenfield,
brownfield/re-planning, ambiguous requirement), `docs/testing-and-tradeoffs.md`
for testing approach and known limitations, and
`docs/final-engineering-summary.md` for the overall plan, risks and
assumptions.

## Prerequisites

- Docker + Docker Compose (v2, i.e. `docker compose`, not the standalone
  `docker-compose` binary - either works, examples below use `docker compose`)
- JDK 21+ (only needed to build/run outside Docker)
- Apache Maven 3.9+ (only needed to build/run outside Docker; a Maven
  wrapper is not checked in, so install Maven locally or use an equivalent)

## Quick start (recommended): everything via Docker Compose

```bash
docker compose up -d --build
```

This starts three containers:

- `url-shortener-postgres` - Postgres 16, exposed on `5432`
- `url-shortener-kafka` - Kafka 3.7 in **KRaft mode** (no Zookeeper),
  exposed on `9092`
- `url-shortener-app` - the Spring Boot app (multi-stage Maven/Temurin
  build), exposed on `8080`

Wait for the app to report healthy, then confirm:

```bash
curl -s http://localhost:8080/actuator/health
# {"status":"UP"}
```

Tear down:

```bash
docker compose down          # keep the Postgres volume
docker compose down -v       # also wipe the Postgres volume
```

## Building and running locally (without Docker for the app)

Bring up just the infrastructure:

```bash
docker compose up -d postgres kafka
```

Build:

```bash
mvn clean install
```

Run:

```bash
mvn spring-boot:run
```

By default the app expects Postgres/Kafka on `localhost:5432` /
`localhost:9092` (see `src/main/resources/application.yml` for the exact
environment variables it reads: `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER`,
`DB_PASSWORD`, `KAFKA_BOOTSTRAP_SERVERS`, `APP_BASE_URL`).

## Running the test suite

```bash
mvn test
```

Runs 27 tests: pure unit tests, Mockito-based service tests, and full-stack
integration tests against H2 + an embedded Kafka broker (`spring-kafka-test`).
No Docker required for `mvn test` - the integration tests spin up their own
embedded broker and in-memory database.

```
Tests run: 27, Failures: 0, Errors: 0, Skipped: 0
BUILD SUCCESS
```

## API reference

All examples below are **real captured output** from a live
`docker-compose up` run, not hypothetical.

### URL Shortener API

#### Create a short URL (auto-generated code)

```bash
curl -s -i -X POST http://localhost:8080/api/v1/short-urls \
  -H "Content-Type: application/json" \
  -H "X-API-Key: demo-client" \
  -d '{"originalUrl": "https://example.com/very/long/path/to/something"}'
```

```
HTTP/1.1 201
Content-Type: application/json

{"id":1,"shortCode":"1","shortUrl":"http://localhost:8080/1","originalUrl":"https://example.com/very/long/path/to/something","customAlias":false,"active":true,"clickCount":0,"expiresAt":null,"createdAt":"2026-08-18T02:31:00.791090703Z","updatedAt":"2026-08-18T02:31:00.791090703Z"}
```

#### Create with a custom alias

```bash
curl -s -i -X POST http://localhost:8080/api/v1/short-urls \
  -H "Content-Type: application/json" \
  -H "X-API-Key: demo-client" \
  -d '{"originalUrl": "https://anthropic.com", "customAlias": "claude-home"}'
```

```
HTTP/1.1 201
{"id":2,"shortCode":"claude-home","shortUrl":"http://localhost:8080/claude-home","originalUrl":"https://anthropic.com","customAlias":true,"active":true,"clickCount":0,"expiresAt":null,"createdAt":"2026-08-18T02:31:01.196546617Z","updatedAt":"2026-08-18T02:31:01.196546617Z"}
```

#### Alias collision -> 409

```bash
curl -s -i -X POST http://localhost:8080/api/v1/short-urls \
  -H "Content-Type: application/json" \
  -d '{"originalUrl": "https://example.com/other", "customAlias": "claude-home"}'
```

```
HTTP/1.1 409
{"timestamp":"2026-08-18T02:31:09.453330424Z","status":409,"error":"Conflict","message":"Short code or alias already in use: claude-home"}
```

#### Redirect

```bash
curl -s -i -o /dev/null -w "HTTP %{http_code}\nLocation: %{redirect_url}\n" http://localhost:8080/claude-home
```

```
HTTP 302
Location: https://anthropic.com/
```

Redirect lookups are cache-aside via Caffeine: the first lookup for a code
hits Postgres, subsequent lookups are served from cache until the entry
expires or is evicted on deactivation.

#### Click analytics (async recording, verified after 1s)

```bash
curl -s http://localhost:8080/api/v1/short-urls/1/analytics
```

```json
{"shortCode":"1","originalUrl":"https://example.com/very/long/path/to/something","totalClicks":1,"recentClicks":[{"clickedAt":"2026-08-18T02:31:08.042967Z","referrer":null,"userAgent":"curl/8.7.1"}]}
```

The redirect response returns immediately; click recording happens on a
dedicated async executor and never adds latency to the 302.

#### Idempotency-Key replay

```bash
curl -s -i -X POST http://localhost:8080/api/v1/short-urls \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-idem-key-001" \
  -d '{"originalUrl": "https://example.com/idempotent-demo"}'
# -> 201, id 3, shortCode "3"

curl -s -i -X POST http://localhost:8080/api/v1/short-urls \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-idem-key-001" \
  -d '{"originalUrl": "https://example.com/idempotent-demo"}'
# -> 201, SAME id 3, SAME shortCode "3" - no duplicate resource created
```

Both responses are byte-identical (id 3, shortCode "3") - the second
request replayed the stored result instead of creating a new row.

#### Validation error -> 400

```bash
curl -s -i -X POST http://localhost:8080/api/v1/short-urls \
  -H "Content-Type: application/json" \
  -d '{"originalUrl": "not-a-valid-url"}'
```

```
HTTP/1.1 400
{"timestamp":"2026-08-18T02:31:17.275009242Z","status":400,"error":"Bad Request","message":"originalUrl: originalUrl must be an absolute http(s) URL"}
```

#### Deactivate

```bash
curl -s -i -X DELETE http://localhost:8080/api/v1/short-urls/claude-home
# -> 204 No Content

curl -s -i -o /dev/null -w "HTTP %{http_code}\n" http://localhost:8080/claude-home
# -> HTTP 404 (deactivated short URLs no longer redirect)
```

#### Rate limiting -> 429

Per-API-key in-memory token bucket, default capacity 60 requests/minute
(`app.rate-limit.capacity` / `app.rate-limit.refill-period-seconds`).
Live-tested with a 65-request burst on a fresh key:

```bash
for i in $(seq 1 65); do
  curl -s -o /dev/null -w "%{http_code} " -X POST http://localhost:8080/api/v1/short-urls \
    -H "Content-Type: application/json" -H "X-API-Key: burst-test" \
    -d '{"originalUrl": "https://example.com/burst-'"$i"'"}'
done
```

Requests 1-60 all returned `201`; request 61 onward returned `429`:

```
HTTP/1.1 429
{"timestamp":"2026-08-18T02:31:37.864178849Z","status":429,"error":"Too Many Requests","message":"Rate limit exceeded for client: burst-test"}
```

### Saga Orchestration API

#### Start a saga run

```bash
curl -s -i -X POST http://localhost:8080/api/v1/saga/start \
  -H "Content-Type: application/json" \
  -d '{"featureName": "bulk-import-urls", "requirementText": "Allow uploading a CSV of URLs to shorten in bulk, maybe with a size limit TBD.", "destructiveChange": false}'
```

```
HTTP/1.1 202
{"sagaId":"20f03b5b-1b19-4c66-8756-a8e737faa3e9","status":"STARTED","message":"Saga started; requirements-analysis stage will pick it up asynchronously"}
```

#### Check status (3 seconds later - full choreography already ran)

```bash
curl -s http://localhost:8080/api/v1/saga/20f03b5b-1b19-4c66-8756-a8e737faa3e9/status
```

```json
{
  "sagaId": "20f03b5b-1b19-4c66-8756-a8e737faa3e9",
  "status": "AWAITING_APPROVAL",
  "currentStage": "release-readiness",
  "context": {
    "ambiguityFlags": ["tbd", "maybe"],
    "clarifications": "flagged ambiguous terms treated as assumptions, see ambiguityFlags",
    "impactedModules": ["ShortUrlController", "ShortUrlService", "ShortUrlRepository"],
    "testCases": ["create short URL returns 201 with short code", "duplicate custom alias returns 409", "redirect on unknown code returns 404", "redirect on known code returns 302"],
    "summary": "4 passed, 0 failed"
  },
  "stages": [
    {"stageName": "requirements-analysis", "status": "COMPLETED"},
    {"stageName": "design", "status": "COMPLETED"},
    {"stageName": "implementation", "status": "COMPLETED"},
    {"stageName": "test-generation", "status": "COMPLETED"},
    {"stageName": "integration-aggregator", "status": "COMPLETED"},
    {"stageName": "testing", "status": "COMPLETED"},
    {"stageName": "documentation", "status": "COMPLETED"},
    {"stageName": "release-readiness", "status": "RUNNING"}
  ],
  "approvals": [
    {"stageName": "release-readiness", "status": "PENDING"}
  ]
}
```

(Trimmed for readability - the real response includes full context,
timestamps and attempt counts for every field; see `docs/scenarios.md` for
the untrimmed capture.)

#### Approve the release-readiness checkpoint

```bash
curl -s -i -X POST http://localhost:8080/api/v1/saga/20f03b5b-1b19-4c66-8756-a8e737faa3e9/approve \
  -H "Content-Type: application/json" \
  -d '{"approved": true, "decidedBy": "engineering-lead", "notes": "Looks good, ship it"}'
```

```
HTTP/1.1 200
{"id":1,"sagaId":"20f03b5b-1b19-4c66-8756-a8e737faa3e9","stageName":"release-readiness","status":"APPROVED","requestedAt":"2026-08-18T02:31:44.146687Z","decidedAt":"2026-08-18T02:31:59.974430859Z","decidedBy":"engineering-lead","notes":"Looks good, ship it"}
```

Saga status flips to `COMPLETED` within ~100ms of the approval event
landing.

#### Guardrail blocking an unacknowledged destructive change

```bash
curl -s -X POST http://localhost:8080/api/v1/saga/start \
  -H "Content-Type: application/json" \
  -d '{"featureName": "drop-legacy-table", "requirementText": "Drop the deprecated clicks table.", "destructiveChange": true}'
```

Two seconds later:

```json
{
  "status": "FAILED",
  "currentStage": "implementation",
  "stages": [
    {"stageName": "requirements-analysis", "status": "COMPLETED"},
    {"stageName": "design", "status": "COMPLETED"},
    {"stageName": "implementation", "status": "FAILED",
     "lastError": "Blocked by guardrail: Destructive change requires explicit human acknowledgement (destructiveChangeAcknowledged=true) before implementation can complete"},
    {"stageName": "test-generation", "status": "COMPLETED"}
  ]
}
```

`integration-aggregator`, `testing`, `documentation` and
`release-readiness` never appear - no completion event was ever published
for `implementation`, so nothing downstream had a reason to fire.

#### Dynamic re-planning

```bash
curl -s -i -X POST http://localhost:8080/api/v1/saga/20f03b5b-1b19-4c66-8756-a8e737faa3e9/requirements-changed \
  -H "Content-Type: application/json" \
  -d '{"updatedRequirementText": "Allow uploading a CSV of URLs to shorten in bulk, capped at 10,000 rows per file."}'
```

```
HTTP/1.1 202
{"sagaId":"20f03b5b-1b19-4c66-8756-a8e737faa3e9","status":"REPLAN_TRIGGERED","message":"Re-planning triggered from requirements-analysis"}
```

Status two seconds later: `requirementText` updated, `context.revision`
bumped `0 -> 1`, every stage's `completedAt` timestamp moved to the re-plan
time (proving genuine re-execution, not a no-op), status cycled back to
`AWAITING_APPROVAL` - all on the same `sagaId`, no restart.

#### Safe-stop

```bash
curl -s -i -X POST http://localhost:8080/api/v1/saga/cfcd8dd0-6fa7-4e67-8059-75897bee84e9/safe-stop
```

```
HTTP/1.1 200
{"sagaId":"cfcd8dd0-6fa7-4e67-8059-75897bee84e9","status":"SAFE_STOPPED","message":"Safe-stop flag set; in-flight stages will halt before their next action"}
```

Verified live: a subsequent `requirements-changed` call against this saga
returned `202` (accepted at the API layer) but `requirements-analysis`'s
`completedAt` timestamp never moved and three `SAFE_STOP_HALTED` rows
appeared in the audit trail - the stage genuinely refused to act.

#### Compensating rollback (manually triggered against the real broker)

To prove the rollback consumer path works against a genuine Kafka broker
(not just a mocked test), a `ROLLBACK_REQUESTED` event was published
directly to the `stage.design.rollback-requested` topic:

```bash
docker exec -i url-shortener-kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:19092 --topic stage.design.rollback-requested <<'EOF'
{"sagaId":"20f03b5b-1b19-4c66-8756-a8e737faa3e9","stageName":"implementation","eventType":"ROLLBACK_REQUESTED","revision":1,"occurredAt":"2026-08-18T03:00:00Z","message":"manual live-test of compensating rollback","context":{}}
EOF
```

`design`'s stage status flipped to `ROLLED_BACK` within 2 seconds, and
`GET /api/v1/saga/metrics` reflected `"totalRollbacks":1`.

#### Audit trail (per saga)

```bash
curl -s http://localhost:8080/api/v1/saga/20f03b5b-1b19-4c66-8756-a8e737faa3e9/audit-trail
```

Returns every event for that saga in order, each with full payload and
headers, e.g.:

```json
{
  "id": 1,
  "sagaId": "20f03b5b-1b19-4c66-8756-a8e737faa3e9",
  "stageName": "saga-started",
  "eventType": "STARTED",
  "topic": "saga.started",
  "outcome": "STARTED",
  "payload": "{\"sagaId\":\"...\",\"stageName\":\"saga-started\",\"eventType\":\"STARTED\",\"revision\":0,...}",
  "headers": "{\"X-Saga-Id\":\"...\",\"X-Stage-Name\":\"saga-started\",\"X-Event-Type\":\"STARTED\",\"X-Revision\":\"0\"}",
  "occurredAt": "2026-08-18T02:31:43.495511Z"
}
```

#### All audit log entries (system-wide)

```bash
curl -s http://localhost:8080/api/v1/saga/audit-log
```

#### List all sagas

```bash
curl -s http://localhost:8080/api/v1/saga
```

```json
[{"sagaId":"20f03b5b-1b19-4c66-8756-a8e737faa3e9","featureName":"bulk-import-urls","status":"COMPLETED","currentStage":"release-readiness","createdAt":"2026-08-18T02:31:43.494539Z","updatedAt":"2026-08-18T02:32:00.011257Z"}]
```

#### Reliability metrics

```bash
curl -s http://localhost:8080/api/v1/saga/metrics
```

```json
{"totalSagas":3,"completedSagas":1,"failedSagas":1,"inProgressSagas":1,"sagaSuccessRate":0.5,"totalStageAttempts":20,"totalRetries":0,"retryFrequency":0.0,"totalRollbacks":1,"rollbackFrequency":0.05,"averageMttrSeconds":0.0,"averageEndToEndLatencySeconds":386.354,"perStage":{"test-generation":{"completed":3,"failed":0,"successRate":1.0},"release-readiness":{"completed":1,"failed":0,"successRate":1.0},"integration-aggregator":{"completed":2,"failed":0,"successRate":1.0},"implementation":{"completed":2,"failed":1,"successRate":0.6666666666666666},"design":{"completed":2,"failed":0,"successRate":1.0},"documentation":{"completed":2,"failed":0,"successRate":1.0},"testing":{"completed":2,"failed":0,"successRate":1.0},"requirements-analysis":{"completed":3,"failed":0,"successRate":1.0}}}
```

#### Micrometer / Prometheus metrics

```bash
curl -s http://localhost:8080/actuator/metrics/saga.stage.completed
```

```json
{"name":"saga.stage.completed","measurements":[{"statistic":"COUNT","value":17.0}],"availableTags":[{"tag":"stage","values":["test-generation","release-readiness","integration-aggregator","implementation","testing","documentation","design","requirements-analysis"]}]}
```

```bash
curl -s http://localhost:8080/actuator/prometheus | grep saga_stage
```

```
saga_stage_completed_total{stage="design"} 2.0
saga_stage_completed_total{stage="documentation"} 2.0
saga_stage_completed_total{stage="implementation"} 2.0
saga_stage_completed_total{stage="integration-aggregator"} 4.0
saga_stage_completed_total{stage="release-readiness"} 1.0
saga_stage_completed_total{stage="requirements-analysis"} 2.0
saga_stage_completed_total{stage="test-generation"} 2.0
saga_stage_completed_total{stage="testing"} 2.0
```

### Health

```bash
curl -s http://localhost:8080/actuator/health
# {"status":"UP"}
```

## Project layout

```
com.mdahamed.urlshortener/   the product - see docs/architecture-overview.md
com.mdahamed.saga/           the orchestration engine
docs/                        architecture, scenarios, testing/trade-offs, summary
src/main/resources/db/migration/   Flyway migrations (V1-V3)
docker-compose.yml            Kafka (KRaft) + Postgres + app
Dockerfile                    multi-stage Maven/Temurin build
```

## Notes on environment used for development

Built and tested on JDK 25 locally (the Docker build uses JDK 21, matching
the `<java.version>` compiler target in `pom.xml`); Lombok is pinned to
`1.18.38` in `pom.xml` with explicit `annotationProcessorPaths` in the
compiler plugin configuration for reliable annotation processing across
JDK versions.
