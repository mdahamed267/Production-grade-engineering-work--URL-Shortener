package com.mdahamed.saga.lifecycle;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mdahamed.saga.audit.SagaInstance;
import com.mdahamed.saga.audit.SagaInstanceRepository;
import com.mdahamed.saga.audit.SagaStatus;
import com.mdahamed.saga.event.SagaEventPublisher;
import com.mdahamed.saga.event.SagaTopics;
import com.mdahamed.saga.event.StageEvent;
import com.mdahamed.saga.event.StageEventType;
import com.mdahamed.saga.event.StageNames;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Entry point into the choreography from the outside world. This service
 * creates the saga_instances row (the lineage source of truth) and
 * publishes exactly one event: saga.started. Everything after that is
 * handled by independent stage consumers reacting to topics - this class
 * has no knowledge of, and makes no decisions about, what happens next.
 */
@Service
@RequiredArgsConstructor
public class SagaLifecycleService {

    private final SagaInstanceRepository sagaInstanceRepository;
    private final SagaEventPublisher publisher;
    private final ObjectMapper objectMapper;

    @Transactional
    public UUID startSaga(String featureName, String requirementText, boolean destructiveChange) {
        UUID sagaId = UUID.randomUUID();

        SagaInstance saga = new SagaInstance();
        saga.setSagaId(sagaId);
        saga.setFeatureName(featureName);
        saga.setRequirementText(requirementText);
        saga.setStatus(SagaStatus.STARTED);
        saga.setCurrentStage("saga-started");
        saga.setSafeStop(false);

        Map<String, Object> initialContext = new LinkedHashMap<>();
        initialContext.put("revision", 0);
        initialContext.put("featureName", featureName);
        initialContext.put("destructiveChange", destructiveChange);
        saga.setContext(writeContext(initialContext));

        sagaInstanceRepository.save(saga);

        publisher.publish(SagaTopics.SAGA_STARTED,
                StageEvent.of(sagaId, "saga-started", StageEventType.STARTED, 0,
                        "Saga started for feature: " + featureName, initialContext));

        return sagaId;
    }

    /**
     * Dynamic re-planning entry point: an upstream artifact (the
     * requirement) changed after downstream stages may already have run.
     * This does NOT create a new saga or restart stage_executions from
     * scratch - it bumps the revision and republishes
     * saga.requirements-changed, which RequirementsAnalysisStage picks up
     * and re-runs, cascading through the same normal topic edges to
     * whichever downstream stages are still reachable.
     */
    @Transactional
    public void requirementsChanged(UUID sagaId, String updatedRequirementText) {
        SagaInstance saga = sagaInstanceRepository.findById(sagaId)
                .orElseThrow(() -> new IllegalStateException("Unknown saga: " + sagaId));

        Map<String, Object> context = readContext(saga);
        int newRevision = ((Number) context.getOrDefault("revision", 0)).intValue() + 1;
        context.put("revision", newRevision);
        context.put("requirementsChangeReason", "requirement text updated by human");

        saga.setRequirementText(updatedRequirementText);
        saga.setContext(writeContext(context));
        saga.setStatus(SagaStatus.IN_PROGRESS);
        sagaInstanceRepository.save(saga);

        publisher.publish(SagaTopics.REQUIREMENTS_CHANGED,
                StageEvent.of(sagaId, StageNames.REQUIREMENTS_ANALYSIS, StageEventType.REPLAN_TRIGGERED, newRevision,
                        "Requirement text changed, re-planning from requirements-analysis", context));
    }

    @Transactional
    public void setSafeStop(UUID sagaId, boolean safeStop) {
        SagaInstance saga = sagaInstanceRepository.findById(sagaId)
                .orElseThrow(() -> new IllegalStateException("Unknown saga: " + sagaId));
        saga.setSafeStop(safeStop);
        if (safeStop) {
            saga.setStatus(SagaStatus.SAFE_STOPPED);
        }
        sagaInstanceRepository.save(saga);
    }

    private Map<String, Object> readContext(SagaInstance saga) {
        try {
            if (saga.getContext() == null || saga.getContext().isBlank()) {
                return new LinkedHashMap<>();
            }
            return objectMapper.readValue(saga.getContext(), new com.fasterxml.jackson.core.type.TypeReference<>() {
            });
        } catch (Exception e) {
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
}
