package com.mdahamed.saga.stage;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mdahamed.saga.audit.*;
import com.mdahamed.saga.event.SagaEventPublisher;
import com.mdahamed.saga.event.StageEvent;
import com.mdahamed.saga.event.StageEventType;
import com.mdahamed.saga.guardrail.GuardrailResult;
import com.mdahamed.saga.guardrail.GuardrailService;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * Shared plumbing every stage consumer/producer component builds on:
 * safe-stop checks, entry-gate bookkeeping (stage_executions), bounded
 * local retry with backoff, guardrail evaluation before publishing a
 * success event, and cross-stage context merge (the lineage store on
 * saga_instances.context).
 *
 * This class deliberately contains NO sequencing decisions - it never
 * decides "what topic to consume/publish next". That stays in each stage
 * class. This is what keeps the design a true choreography: this shared
 * support is a library, not an orchestrator.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class StageRuntimeSupport {

    private static final int MAX_ATTEMPTS = 3;
    private static final long BACKOFF_BASE_MILLIS = 200L;

    private final SagaInstanceRepository sagaInstanceRepository;
    private final StageExecutionRepository stageExecutionRepository;
    private final GuardrailService guardrailService;
    private final SagaEventPublisher publisher;
    private final AuditService auditService;
    private final ObjectMapper objectMapper;
    private final MeterRegistry meterRegistry;
    private final StageExecutionCreator stageExecutionCreator;

    public boolean isSafeStopped(UUID sagaId) {
        return sagaInstanceRepository.findById(sagaId)
                .map(SagaInstance::isSafeStop)
                .orElse(false);
    }

    /**
     * Returns true if this (saga, stage) has already reached COMPLETED for
     * this exact revision (or a newer one) - i.e. this is a duplicate
     * delivery of already-done work, not a genuine re-plan. Consumers use
     * this to stay idempotent under at-least-once delivery.
     *
     * Deliberately compares against the revision THIS STAGE last completed
     * (stage_executions.completed_revision), not the saga's current global
     * revision counter: that counter is bumped by SagaLifecycleService
     * BEFORE the re-plan event is even published, so comparing against it
     * would make every stage think it's already up to date the instant a
     * re-plan is triggered, defeating re-planning entirely.
     */
    @Transactional
    public boolean alreadyCompletedForRevision(UUID sagaId, String stageName, int incomingRevision) {
        return stageExecutionRepository.findBySagaIdAndStageName(sagaId, stageName)
                .filter(se -> StageStatus.COMPLETED.equals(se.getStatus()))
                .filter(se -> se.getCompletedRevision() >= incomingRevision)
                .isPresent();
    }

    /**
     * Multiple stage components can legitimately race to first touch the
     * same (saga, stage) row - most notably IntegrationAggregatorStage,
     * whose two listener methods (implementation-completed and
     * test-generation-completed) run on independent consumer threads and
     * can both attempt to create the aggregator's own stage_execution row
     * at nearly the same time. The DB unique constraint on
     * (saga_id, stage_name) is the actual source of truth that prevents a
     * duplicate row; on a race this catches the constraint violation and
     * falls back to updating the row the other thread just created instead
     * of failing the whole stage.
     */
    @Transactional
    public StageExecution beginAttempt(UUID sagaId, String stageName) {
        Optional<StageExecution> existing = stageExecutionRepository.findBySagaIdAndStageName(sagaId, stageName);
        if (existing.isPresent()) {
            return touchRunning(existing.get());
        }
        try {
            return touchRunning(stageExecutionCreator.createPending(sagaId, stageName));
        } catch (DataIntegrityViolationException raceLostToAnotherThread) {
            StageExecution winner = stageExecutionRepository.findBySagaIdAndStageName(sagaId, stageName)
                    .orElseThrow(() -> raceLostToAnotherThread);
            return touchRunning(winner);
        }
    }

    private StageExecution touchRunning(StageExecution execution) {
        execution.setStatus(StageStatus.RUNNING);
        if (execution.getStartedAt() == null) {
            execution.setStartedAt(Instant.now());
        }
        return stageExecutionRepository.save(execution);
    }

    @Transactional
    public void markCompleted(UUID sagaId, String stageName, int revision) {
        stageExecutionRepository.findBySagaIdAndStageName(sagaId, stageName).ifPresent(se -> {
            se.setStatus(StageStatus.COMPLETED);
            se.setCompletedAt(Instant.now());
            se.setCompletedRevision(Math.max(revision, se.getCompletedRevision()));
            stageExecutionRepository.save(se);
            if (se.getStartedAt() != null) {
                meterRegistry.timer("saga.stage.duration", "stage", stageName)
                        .record(java.time.Duration.between(se.getStartedAt(), se.getCompletedAt()));
            }
        });
        meterRegistry.counter("saga.stage.completed", "stage", stageName).increment();
    }

    @Transactional
    public void markFailed(UUID sagaId, String stageName, String error) {
        stageExecutionRepository.findBySagaIdAndStageName(sagaId, stageName).ifPresent(se -> {
            se.setStatus(StageStatus.FAILED);
            se.setLastError(error);
            stageExecutionRepository.save(se);
        });
        meterRegistry.counter("saga.stage.failed", "stage", stageName).increment();
        updateSagaStatus(sagaId, SagaStatus.FAILED, stageName);
    }

    @Transactional
    public void markRolledBack(UUID sagaId, String stageName) {
        stageExecutionRepository.findBySagaIdAndStageName(sagaId, stageName).ifPresent(se -> {
            se.setStatus(StageStatus.ROLLED_BACK);
            stageExecutionRepository.save(se);
        });
        meterRegistry.counter("saga.stage.rolled_back", "stage", stageName).increment();
    }

    @Transactional
    public void updateSagaStatus(UUID sagaId, String status, String currentStage) {
        sagaInstanceRepository.findById(sagaId).ifPresent(saga -> {
            saga.setStatus(status);
            saga.setCurrentStage(currentStage);
            sagaInstanceRepository.save(saga);
        });
    }

    @Transactional
    public Map<String, Object> readContext(UUID sagaId) {
        return sagaInstanceRepository.findById(sagaId)
                .map(saga -> parseContext(saga.getContext()))
                .orElseGet(HashMap::new);
    }

    @Transactional
    public Map<String, Object> mergeContext(UUID sagaId, Map<String, Object> updates) {
        SagaInstance saga = sagaInstanceRepository.findById(sagaId)
                .orElseThrow(() -> new IllegalStateException("Unknown saga: " + sagaId));
        Map<String, Object> merged = parseContext(saga.getContext());
        merged.putAll(updates);
        saga.setContext(writeContext(merged));
        sagaInstanceRepository.save(saga);
        return merged;
    }

    private Map<String, Object> parseContext(String json) {
        try {
            if (json == null || json.isBlank()) {
                return new LinkedHashMap<>();
            }
            return objectMapper.readValue(json, new TypeReference<>() {
            });
        } catch (Exception e) {
            log.warn("Failed to parse saga context JSON, starting fresh: {}", e.getMessage());
            return new LinkedHashMap<>();
        }
    }

    private String writeContext(Map<String, Object> context) {
        try {
            return objectMapper.writeValueAsString(context);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to serialize saga context", e);
        }
    }

    /**
     * Bounded local retry with linear backoff. Each failed attempt is
     * recorded to the audit log as a RETRY outcome (not published to
     * Kafka - it's a local, in-process retry of the stage's own work, not
     * a new choreography event) so retry frequency is visible in metrics.
     * Throws the last exception if all attempts are exhausted.
     */
    public <T> T withRetry(UUID sagaId, String stageName, Supplier<T> work) {
        RuntimeException lastError = null;
        for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
            try {
                return work.get();
            } catch (RuntimeException ex) {
                lastError = ex;
                recordRetryAudit(sagaId, stageName, attempt, ex.getMessage());
                if (attempt < MAX_ATTEMPTS) {
                    sleepBackoff(attempt);
                }
            }
        }
        throw lastError;
    }

    private void sleepBackoff(int attempt) {
        try {
            Thread.sleep(BACKOFF_BASE_MILLIS * attempt);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

    private void recordRetryAudit(UUID sagaId, String stageName, int attempt, String reason) {
        StageEvent retryEvent = StageEvent.of(sagaId, stageName, StageEventType.RETRY, 0,
                "attempt " + attempt + " of " + MAX_ATTEMPTS + ": " + reason, Map.of());
        auditService.record("internal:retry", retryEvent, Map.of(), StageEventType.RETRY.name());
        stageExecutionRepository.findBySagaIdAndStageName(sagaId, stageName).ifPresent(se -> {
            se.setAttemptCount(se.getAttemptCount() + 1);
            stageExecutionRepository.save(se);
        });
        meterRegistry.counter("saga.stage.retry", "stage", stageName).increment();
    }

    public GuardrailResult evaluateGuardrails(String stageName, String message, Map<String, Object> context) {
        return guardrailService.evaluate(stageName, message, context);
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void recordGuardrailBlocked(UUID sagaId, String stageName, String reason) {
        StageEvent blocked = StageEvent.of(sagaId, stageName, StageEventType.GUARDRAIL_BLOCKED, 0, reason, Map.of());
        auditService.record("internal:guardrail", blocked, Map.of(), StageEventType.GUARDRAIL_BLOCKED.name());
        markFailed(sagaId, stageName, "Blocked by guardrail: " + reason);
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void recordSafeStopHalted(UUID sagaId, String stageName) {
        StageEvent halted = StageEvent.of(sagaId, stageName, StageEventType.SAFE_STOP_HALTED, 0,
                "Saga is flagged safe-stop; stage skipped its work", Map.of());
        auditService.record("internal:safe-stop", halted, Map.of(), StageEventType.SAFE_STOP_HALTED.name());
    }

    public SagaEventPublisher publisher() {
        return publisher;
    }
}
