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
 * Parallel branch A from design.completed (branch B is TestGenerationStage,
 * consuming the SAME topic under a different consumer group so both
 * receive every design-completed event independently - this is the
 * fan-out). IntegrationAggregatorStage synchronizes both branches before
 * anything downstream of testing proceeds.
 *
 * On exhausting local retries this stage publishes both an
 * IMPLEMENTATION_FAILED observability event and a DESIGN_ROLLBACK_REQUESTED
 * compensating event upstream - the compensating-event rollback pattern.
 * It also listens for a compensating rollback request from TestingStage.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class ImplementationStage {

    private static final String STAGE = StageNames.IMPLEMENTATION;

    private final StageRuntimeSupport support;

    @KafkaListener(topics = SagaTopics.DESIGN_COMPLETED, groupId = "sdlc-implementation")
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

    @KafkaListener(topics = SagaTopics.IMPLEMENTATION_ROLLBACK_REQUESTED, groupId = "sdlc-implementation-rollback")
    public void onRollbackRequested(StageEvent event, Acknowledgment ack) {
        try {
            log.warn("Compensating rollback requested for implementation stage, saga {}: {}", event.sagaId(), event.message());
            support.markRolledBack(event.sagaId(), STAGE);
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
            Map<String, Object> implementation = support.withRetry(sagaId, STAGE, () -> implement(upstreamContext));

            // Guardrails must see the FULL accumulated saga context (e.g.
            // destructiveChange, set back at saga start), not just this
            // stage's own incremental output - merge first, then evaluate.
            Map<String, Object> merged = support.mergeContext(sagaId, implementation);

            GuardrailResult guardrail = support.evaluateGuardrails(STAGE, null, merged);
            if (!guardrail.passed()) {
                support.recordGuardrailBlocked(sagaId, STAGE, guardrail.reason());
                return;
            }

            support.markCompleted(sagaId, STAGE, revision);

            support.publisher().publish(SagaTopics.IMPLEMENTATION_COMPLETED,
                    StageEvent.of(sagaId, STAGE, StageEventType.COMPLETED, revision,
                            "Implementation complete: " + implementation.get("filesChanged"), merged));
        } catch (RuntimeException ex) {
            support.markFailed(sagaId, STAGE, ex.getMessage());
            support.publisher().publish(SagaTopics.IMPLEMENTATION_FAILED,
                    StageEvent.of(sagaId, STAGE, StageEventType.FAILED, revision, ex.getMessage(), Map.of()));
            support.publisher().publish(SagaTopics.DESIGN_ROLLBACK_REQUESTED,
                    StageEvent.of(sagaId, STAGE, StageEventType.ROLLBACK_REQUESTED, revision,
                            "Implementation failed after retries: " + ex.getMessage(), Map.of()));
        }
    }

    /**
     * Simulated implementation step: this is the same repo you're reading -
     * it "produces" the URL shortener's controller/service/repository
     * changes designed by DesignStage. Modeled as data here so the saga
     * engine and the product it describes stay decoupled artifacts.
     */
    private Map<String, Object> implement(Map<String, Object> upstreamContext) {
        Object modules = upstreamContext == null ? null : upstreamContext.get("impactedModules");
        return Map.of(
                "filesChanged", List.of("ShortUrlController.java", "ShortUrlService.java", "ShortUrlRepository.java"),
                "implementationNotes", "Implemented against design contract for modules: " + modules
        );
    }
}
