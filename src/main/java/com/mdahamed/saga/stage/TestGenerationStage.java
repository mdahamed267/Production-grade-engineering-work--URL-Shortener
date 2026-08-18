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

import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Parallel branch B from design.completed - runs concurrently with
 * ImplementationStage (separate consumer group on the same topic).
 * IntegrationAggregatorStage waits for both branches before publishing
 * integration.ready.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class TestGenerationStage {

    private static final String STAGE = StageNames.TEST_GENERATION;

    private final StageRuntimeSupport support;

    @KafkaListener(topics = SagaTopics.DESIGN_COMPLETED, groupId = "sdlc-test-generation")
    public void onDesignCompleted(StageEvent event, Acknowledgment ack) {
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

        try {
            Map<String, Object> testPlan = support.withRetry(sagaId, STAGE, () -> generateTestPlan(upstreamContext));
            Map<String, Object> merged = support.mergeContext(sagaId, testPlan);

            GuardrailResult guardrail = support.evaluateGuardrails(STAGE, null, merged);
            if (!guardrail.passed()) {
                support.recordGuardrailBlocked(sagaId, STAGE, guardrail.reason());
                return;
            }

            support.markCompleted(sagaId, STAGE, revision);

            support.publisher().publish(SagaTopics.TEST_GENERATION_COMPLETED,
                    StageEvent.of(sagaId, STAGE, StageEventType.COMPLETED, revision,
                            "Test plan generated: " + testPlan.get("testCases"), merged));
        } catch (RuntimeException ex) {
            support.markFailed(sagaId, STAGE, ex.getMessage());
        }
    }

    /**
     * Simulated test-case generation: derives test cases from the same
     * design contract implementation is building against, independently
     * and in parallel with it.
     */
    private Map<String, Object> generateTestPlan(Map<String, Object> upstreamContext) {
        Object modules = upstreamContext == null ? null : upstreamContext.get("impactedModules");
        return Map.of(
                "testCases", List.of(
                        "create short URL returns 201 with short code",
                        "duplicate custom alias returns 409",
                        "redirect on unknown code returns 404",
                        "redirect on known code returns 302"
                ),
                "testPlanNotes", "Derived for modules: " + modules
        );
    }
}
