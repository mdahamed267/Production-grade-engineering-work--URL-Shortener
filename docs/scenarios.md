# Worked Scenarios

All three scenarios below were run live against `docker-compose up` (real
Kafka + Postgres, not the embedded-Kafka test suite) and the request/response
pairs quoted here are copied from that actual run.

## 1. Greenfield: bulk URL import

**Requirement as given:** "Allow uploading a CSV of URLs to shorten in
bulk, maybe with a size limit TBD."

### Decomposition

This is intentionally the SAME requirement text used for the ambiguous
scenario below, run through `RequirementsAnalysisStage` - decomposition and
ambiguity-handling are shown together here, then the ambiguous scenario
explains the mechanism in more depth.

`RequirementsAnalysisStage` normalizes the free-text requirement and flags
ambiguity markers. `DesignStage` decomposes it into impacted modules. From
there `ImplementationStage` and `TestGenerationStage` run in parallel
(fan-out from `design.completed`), `IntegrationAggregatorStage` waits for
both, `TestingStage` executes the generated plan, `DocumentationStage`
produces artifacts, and `ReleaseReadinessStage` opens a human approval
checkpoint.

### Orchestration (real run)

```
POST /api/v1/saga/start
{"featureName": "bulk-import-urls",
 "requirementText": "Allow uploading a CSV of URLs to shorten in bulk, maybe with a size limit TBD.",
 "destructiveChange": false}

-> 202 {"sagaId":"20f03b5b-1b19-4c66-8756-a8e737faa3e9","status":"STARTED", ...}
```

Three seconds later, `GET /api/v1/saga/{id}/status` showed **every stage
already COMPLETED** except `release-readiness` (RUNNING, an approval
checkpoint open):

```
"stages":[
 {"stageName":"requirements-analysis","status":"COMPLETED", ...},
 {"stageName":"design","status":"COMPLETED", ...},
 {"stageName":"implementation","status":"COMPLETED", ...},
 {"stageName":"test-generation","status":"COMPLETED", ...},
 {"stageName":"integration-aggregator","status":"COMPLETED", ...},
 {"stageName":"testing","status":"COMPLETED", ...},
 {"stageName":"documentation","status":"COMPLETED", ...},
 {"stageName":"release-readiness","status":"RUNNING", ...}
]
```

The entire chain - sequential requirements->design, parallel
implementation/test-generation, the aggregator barrier, testing,
documentation - ran in under 700ms with zero central coordination: each
stage fired purely because its subscribed topic received a message.

### Human approval and validation

```
POST /api/v1/saga/{id}/approve
{"approved": true, "decidedBy": "engineering-lead", "notes": "Looks good, ship it"}

-> 200 {"id":1,"sagaId":"...","stageName":"release-readiness","status":"APPROVED", ...}
```

Saga status flipped to `COMPLETED` within 100ms. The full audit trail
(`GET /api/v1/saga/{id}/audit-trail`) shows 12 rows, one per stage
transition, each with the complete event payload and Kafka headers -
that's the validation artifact: a human (or an auditor) can reconstruct
exactly what happened and why without reading logs.

## 2. Brownfield: re-planning after a requirement changes mid-flight

**Scenario:** the same saga above already completed. A stakeholder then
decides the "size limit TBD" needs to be a hard cap.

### Decomposition

This is core requirement #4's "dynamic re-planning" sub-requirement: an
upstream artifact (the requirement) changes after downstream stages
already ran, and the affected downstream stages must re-run **without a
full restart** - same `sagaId`, same `stage_executions` rows updated in
place, choreography re-triggered through the same topics.

### Orchestration (real run)

```
POST /api/v1/saga/{id}/requirements-changed
{"updatedRequirementText": "Allow uploading a CSV of URLs to shorten in bulk, capped at 10,000 rows per file."}

-> 202 {"sagaId":"20f03b5b-...","status":"REPLAN_TRIGGERED", ...}
```

Two seconds later, `GET /status` showed:

- `requirementText` updated to the new text
- `context.revision` bumped from `0` to `1`
- Every stage's `completedAt` timestamp **updated to the re-plan time**,
  proving they actually re-ran (not just left alone)
- Status cycled back to `AWAITING_APPROVAL` - the human checkpoint fires
  again for the new revision, exactly as it should for anything
  release-bound.

### The bug this caught (kept here because it's instructive)

The first implementation of the revision-comparison check compared an
incoming event's revision against the saga's **current** (global) revision
counter - which `SagaLifecycleService` bumps to 1 **before** publishing the
re-plan event. Every stage then saw "incoming revision 1 <= current
revision 1" and concluded it was already up to date, silently swallowing
the re-plan. Only visible by actually calling the endpoint against a live
system and checking `completedAt` didn't move - not from a unit test of
the comparison function in isolation, since the function's own logic was
locally correct, just fed the wrong operand. The fix tracks, per stage
execution row, the specific revision that stage last completed
(`completed_revision`), and compares against that instead.

### Codebase reasoning

`DesignStage.designFrom()` always resolves to the same
`impactedModules: [ShortUrlController, ShortUrlService, ShortUrlRepository]`
for this feature family - a stand-in for what a real agentic worker would
derive by inspecting the actual `com.mdahamed.urlshortener` package (see
`docs/architecture-overview.md` for the real component map those names
refer to).

## 3. Ambiguous requirement: "maybe with a size limit TBD"

**Scenario:** exercising the same greenfield requirement specifically for
how ambiguity is surfaced rather than silently guessed at.

### How ambiguity is handled

`RequirementsAnalysisStage.analyze()` scans the requirement text for
common ambiguity markers (`tbd`, `maybe`, `should probably`, `figure out`,
`some kind of`, `etc.`) and records which ones fired into
`context.ambiguityFlags`, plus a `clarifications` note explaining the
assumption taken. This is intentionally a **transparent default**, not a
silent one: the flagged terms are visible in the saga's context (and
therefore in the audit trail and the final documentation stage's output),
so a human reviewing the run - or approving the release-readiness gate -
can see exactly which parts of the requirement were ambiguous and what was
assumed, rather than discovering it after the fact.

### Real captured output

```
"context": {
  ...
  "requirementsSummary": "Allow uploading a CSV of URLs to shorten in bulk, maybe with a size limit TBD.",
  "ambiguityFlags": ["tbd", "maybe"],
  "clarifications": "flagged ambiguous terms treated as assumptions, see ambiguityFlags",
  ...
}
```

### Validation

The guardrail layer separately catches a *different* kind of ambiguity -
policy risk, not wording. A second live run started with
`"destructiveChange": true` and no acknowledgement:

```
POST /api/v1/saga/start
{"featureName": "drop-legacy-table",
 "requirementText": "Drop the deprecated clicks table.",
 "destructiveChange": true}
```

`GET /status` two seconds later showed the saga correctly **halted**, not
guessed through:

```
"status": "FAILED",
"currentStage": "implementation",
"stages": [
  {"stageName":"requirements-analysis","status":"COMPLETED"},
  {"stageName":"design","status":"COMPLETED"},
  {"stageName":"implementation","status":"FAILED",
   "lastError":"Blocked by guardrail: Destructive change requires explicit human acknowledgement (destructiveChangeAcknowledged=true) before implementation can complete"},
  {"stageName":"test-generation","status":"COMPLETED"}
  // integration-aggregator, testing, documentation, release-readiness never ran -
  // no completion event was ever published for implementation, so nothing
  // downstream of the aggregator barrier had a reason to fire.
]
```

This is the concrete difference between "ambiguity in wording" (resolved
with a visible, documented assumption so work can proceed) and "ambiguity
that is actually a risk decision" (which the system refuses to resolve on
its own - it stops and requires an explicit human acknowledgement flag
before proceeding, per core requirement #6, Validation and Risk Control).
