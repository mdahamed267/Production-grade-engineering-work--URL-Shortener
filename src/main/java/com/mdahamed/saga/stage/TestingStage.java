package com.mdahamed.saga.stage;

import com.mdahamed.saga.event.SagaTopics;
import com.mdahamed.saga.event.StageEvent;
import com.mdahamed.saga.event.StageEventType;
import com.mdahamed.saga.event.StageNames;
import com.mdahamed.saga.guardrail.GuardrailResult;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.UUID;

/**
 * Consumes integration.ready (published only after the parallel
 * implementation + test-generation branches both complete). Executes the
 * generated test plan. A saga started with context flag
 * forceTestFailure=true deliberately fails here to exercise the
 * compensating-rollback path end to end (see docs/scenarios.md brownfield
 * scenario).
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class TestingStage {

    private static final String STAGE = StageNames.TESTING;

    private final StageRuntimeSupport support;

    @KafkaListener(topics = SagaTopics.INTEGRATION_READY, groupId = "sdlc-testing")
    public void onIntegrationReady(StageEvent event, Acknowledgment ack) {
        try {
            if (event.eventType() != StageEventType.COMPLETED) {
                return;
            }
            process(event.sagaId(), event.revision(), event.context());
        } finally {
            ack.acknowledge();
        }
    }

    private void process(UUID sagaId, int revision, Map<String, Object> upstreamContext) {
        if (support.isSafeStopped(sagaId)) {
            support.recordSafeStopHalted(sagaId, STAGE);
            return;
        }
        if (support.alreadyCompletedForRevision(sagaId, STAGE, revision)) {
            return;
        }

        support.beginAttempt(sagaId, STAGE);

        boolean forceFailure = Boolean.TRUE.equals(upstreamContext != null ? upstreamContext.get("forceTestFailure") : null);

        try {
            Map<String, Object> testResults = support.withRetry(sagaId, STAGE, () -> runTests(forceFailure));
            Map<String, Object> merged = support.mergeContext(sagaId, testResults);

            GuardrailResult guardrail = support.evaluateGuardrails(STAGE, null, merged);
            if (!guardrail.passed()) {
                support.recordGuardrailBlocked(sagaId, STAGE, guardrail.reason());
                return;
            }

            support.markCompleted(sagaId, STAGE, revision);

            support.publisher().publish(SagaTopics.TESTING_COMPLETED,
                    StageEvent.of(sagaId, STAGE, StageEventType.COMPLETED, revision,
                            "Test run: " + testResults.get("summary"), merged));
        } catch (RuntimeException ex) {
            support.markFailed(sagaId, STAGE, ex.getMessage());
            support.publisher().publish(SagaTopics.TESTING_FAILED,
                    StageEvent.of(sagaId, STAGE, StageEventType.FAILED, revision, ex.getMessage(), Map.of()));
            support.publisher().publish(SagaTopics.IMPLEMENTATION_ROLLBACK_REQUESTED,
                    StageEvent.of(sagaId, STAGE, StageEventType.ROLLBACK_REQUESTED, revision,
                            "Tests failed after retries: " + ex.getMessage(), Map.of()));
        }
    }

    private Map<String, Object> runTests(boolean forceFailure) {
        if (forceFailure) {
            throw new IllegalStateException("Simulated test failure (forceTestFailure=true)");
        }
        return Map.of("summary", "4 passed, 0 failed", "testsPassed", 4, "testsFailed", 0);
    }
}
