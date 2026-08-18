package com.mdahamed.saga.stage;

import com.mdahamed.saga.audit.SagaInstance;
import com.mdahamed.saga.audit.SagaInstanceRepository;
import com.mdahamed.saga.audit.SagaStatus;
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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Entry stage of the choreography. Consumes saga.started (the only "kick
 * off" trigger in the whole system) AND saga.requirements-changed (the
 * dynamic re-planning trigger). Both paths converge on the same exit gate:
 * publish stage.requirements-analysis.completed, which is the only thing
 * DesignStage listens to. Re-planning does not restart the saga - it
 * republishes the same completion topic with an incremented revision, so
 * every downstream stage naturally re-runs through its own normal listener.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class RequirementsAnalysisStage {

    private static final String STAGE = StageNames.REQUIREMENTS_ANALYSIS;

    private final StageRuntimeSupport support;
    private final SagaInstanceRepository sagaInstanceRepository;

    @KafkaListener(topics = SagaTopics.SAGA_STARTED, groupId = "sdlc-requirements-analysis")
    public void onSagaStarted(StageEvent event, Acknowledgment ack) {
        try {
            process(event.sagaId(), event.revision());
        } finally {
            ack.acknowledge();
        }
    }

    @KafkaListener(topics = SagaTopics.REQUIREMENTS_CHANGED, groupId = "sdlc-requirements-analysis")
    public void onRequirementsChanged(StageEvent event, Acknowledgment ack) {
        try {
            log.info("Re-planning triggered for saga {}: requirements changed", event.sagaId());
            process(event.sagaId(), event.revision());
        } finally {
            ack.acknowledge();
        }
    }

    private void process(java.util.UUID sagaId, int revision) {
        if (support.isSafeStopped(sagaId)) {
            support.recordSafeStopHalted(sagaId, STAGE);
            return;
        }
        if (support.alreadyCompletedForRevision(sagaId, STAGE, revision)) {
            log.debug("Saga {} stage {} already completed for revision {}, skipping duplicate", sagaId, STAGE, revision);
            return;
        }

        support.beginAttempt(sagaId, STAGE);
        support.updateSagaStatus(sagaId, SagaStatus.IN_PROGRESS, STAGE);

        SagaInstance saga = sagaInstanceRepository.findById(sagaId)
                .orElseThrow(() -> new IllegalStateException("Unknown saga: " + sagaId));

        try {
            Map<String, Object> analysis = support.withRetry(sagaId, STAGE, () -> analyze(saga.getRequirementText()));
            Map<String, Object> merged = support.mergeContext(sagaId, analysis);

            GuardrailResult guardrail = support.evaluateGuardrails(STAGE, saga.getRequirementText(), merged);
            if (!guardrail.passed()) {
                support.recordGuardrailBlocked(sagaId, STAGE, guardrail.reason());
                return;
            }

            int newRevision = ((Number) merged.getOrDefault("revision", 0)).intValue();
            support.markCompleted(sagaId, STAGE, newRevision);

            support.publisher().publish(SagaTopics.REQUIREMENTS_COMPLETED,
                    StageEvent.of(sagaId, STAGE, StageEventType.COMPLETED, newRevision,
                            "Requirements normalized: " + analysis.get("clarifications"), merged));
        } catch (RuntimeException ex) {
            support.markFailed(sagaId, STAGE, ex.getMessage());
            support.publisher().publish(SagaTopics.REQUIREMENTS_COMPLETED,
                    StageEvent.of(sagaId, STAGE, StageEventType.FAILED, revision, ex.getMessage(), Map.of()));
        }
    }

    /**
     * Simulated requirement-understanding step: flags common ambiguity
     * markers so the engineering summary can show what was clarified /
     * assumed, per core requirement #1 (Requirement Understanding).
     */
    private Map<String, Object> analyze(String requirementText) {
        List<String> ambiguityMarkers = List.of("tbd", "maybe", "should probably", "figure out", "some kind of", "etc.");
        List<String> flagged = new ArrayList<>();
        String lower = requirementText.toLowerCase();
        for (String marker : ambiguityMarkers) {
            if (lower.contains(marker)) {
                flagged.add(marker);
            }
        }
        Map<String, Object> result = new java.util.LinkedHashMap<>();
        result.put("requirementsSummary", requirementText.length() > 200
                ? requirementText.substring(0, 200) + "..." : requirementText);
        result.put("ambiguityFlags", flagged);
        result.put("clarifications", flagged.isEmpty()
                ? "requirement is well-specified"
                : "flagged ambiguous terms treated as assumptions, see ambiguityFlags");
        return result;
    }
}
