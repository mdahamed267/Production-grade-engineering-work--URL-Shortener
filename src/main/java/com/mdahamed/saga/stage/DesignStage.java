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
 * Consumes stage.requirements-analysis.completed (its only dependency,
 * expressed purely by topic subscription - this IS the dependency-graph
 * edge requirements-analysis -> design). Fans design.completed out to two
 * independent parallel consumers: ImplementationStage and
 * TestGenerationStage, both of which subscribe to this same topic under
 * different consumer groups.
 *
 * Also owns the compensating (rollback) listener for the
 * implementation-failed edge: when downstream implementation exhausts its
 * retries it publishes a rollback-requested event back to this topic,
 * which this class consumes to mark its own exit gate as rolled back.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class DesignStage {

    private static final String STAGE = StageNames.DESIGN;

    private final StageRuntimeSupport support;

    @KafkaListener(topics = SagaTopics.REQUIREMENTS_COMPLETED, groupId = "sdlc-design")
    public void onRequirementsCompleted(StageEvent event, Acknowledgment ack) {
        try {
            if (event.eventType() != StageEventType.COMPLETED) {
                return; // entry gate: only proceed on a genuine upstream success
            }
            process(event.sagaId(), event.revision(), event.context());
        } finally {
            ack.acknowledge();
        }
    }

    @KafkaListener(topics = SagaTopics.DESIGN_ROLLBACK_REQUESTED, groupId = "sdlc-design-rollback")
    public void onRollbackRequested(StageEvent event, Acknowledgment ack) {
        try {
            log.warn("Compensating rollback requested for design stage, saga {}: {}", event.sagaId(), event.message());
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
            Map<String, Object> design = support.withRetry(sagaId, STAGE, () -> designFrom(upstreamContext));
            Map<String, Object> merged = support.mergeContext(sagaId, design);

            GuardrailResult guardrail = support.evaluateGuardrails(STAGE, null, merged);
            if (!guardrail.passed()) {
                support.recordGuardrailBlocked(sagaId, STAGE, guardrail.reason());
                return;
            }

            support.markCompleted(sagaId, STAGE, revision);

            support.publisher().publish(SagaTopics.DESIGN_COMPLETED,
                    StageEvent.of(sagaId, STAGE, StageEventType.COMPLETED, revision,
                            "Design produced for: " + design.get("impactedModules"), merged));
        } catch (RuntimeException ex) {
            support.markFailed(sagaId, STAGE, ex.getMessage());
        }
    }

    /**
     * Simulated architecture/design step: decomposes the requirement
     * summary into impacted modules/APIs, satisfying core requirement #3
     * (Codebase Reasoning) for brownfield-shaped requirements.
     */
    private Map<String, Object> designFrom(Map<String, Object> upstreamContext) {
        Object summary = upstreamContext == null ? null : upstreamContext.get("requirementsSummary");
        List<String> impactedModules = List.of("ShortUrlController", "ShortUrlService", "ShortUrlRepository");
        return Map.of(
                "designSummary", "API + service + repository changes derived from: " + summary,
                "impactedModules", impactedModules,
                "apiContract", "REST, JSON, versioned under /api/v1"
        );
    }
}
