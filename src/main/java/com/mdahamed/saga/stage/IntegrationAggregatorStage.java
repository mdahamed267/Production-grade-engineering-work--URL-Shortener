package com.mdahamed.saga.stage;

import com.mdahamed.saga.audit.StageExecution;
import com.mdahamed.saga.audit.StageExecutionRepository;
import com.mdahamed.saga.audit.StageStatus;
import com.mdahamed.saga.event.SagaTopics;
import com.mdahamed.saga.event.StageEvent;
import com.mdahamed.saga.event.StageEventType;
import com.mdahamed.saga.event.StageNames;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.Map;
import java.util.UUID;

/**
 * The synchronization point for the parallel fan-out from design.completed.
 * Listens to BOTH implementation.completed and test-generation.completed;
 * only once both are observed as COMPLETED for a saga (tracked via the
 * stage_executions table, not in-memory state, so this survives restarts)
 * does it publish integration.ready. This is a join/barrier, not a
 * decision-maker: it does not tell either branch what to do, it only
 * reacts to what both already independently decided.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class IntegrationAggregatorStage {

    private static final String STAGE = StageNames.INTEGRATION_AGGREGATOR;

    private final StageRuntimeSupport support;
    private final StageExecutionRepository stageExecutionRepository;

    @KafkaListener(topics = SagaTopics.IMPLEMENTATION_COMPLETED, groupId = "sdlc-integration-aggregator")
    public void onImplementationCompleted(StageEvent event, Acknowledgment ack) {
        try {
            tryAggregate(event.sagaId(), event.revision());
        } finally {
            ack.acknowledge();
        }
    }

    @KafkaListener(topics = SagaTopics.TEST_GENERATION_COMPLETED, groupId = "sdlc-integration-aggregator")
    public void onTestGenerationCompleted(StageEvent event, Acknowledgment ack) {
        try {
            tryAggregate(event.sagaId(), event.revision());
        } finally {
            ack.acknowledge();
        }
    }

    @Transactional
    public void tryAggregate(UUID sagaId, int revision) {
        if (support.isSafeStopped(sagaId)) {
            support.recordSafeStopHalted(sagaId, STAGE);
            return;
        }
        if (support.alreadyCompletedForRevision(sagaId, STAGE, revision)) {
            return;
        }

        boolean implementationDone = isCompleted(sagaId, StageNames.IMPLEMENTATION);
        boolean testGenDone = isCompleted(sagaId, StageNames.TEST_GENERATION);

        if (!(implementationDone && testGenDone)) {
            log.debug("Integration aggregator waiting on saga {}: implementation={}, testGeneration={}",
                    sagaId, implementationDone, testGenDone);
            return;
        }

        support.beginAttempt(sagaId, STAGE);
        Map<String, Object> merged = support.mergeContext(sagaId, Map.of("integrationSyncedAt", java.time.Instant.now().toString()));
        support.markCompleted(sagaId, STAGE, revision);

        support.publisher().publish(SagaTopics.INTEGRATION_READY,
                StageEvent.of(sagaId, STAGE, StageEventType.COMPLETED, revision,
                        "Both implementation and test-generation branches completed", merged));
    }

    private boolean isCompleted(UUID sagaId, String stageName) {
        return stageExecutionRepository.findBySagaIdAndStageName(sagaId, stageName)
                .map(StageExecution::getStatus)
                .filter(StageStatus.COMPLETED::equals)
                .isPresent();
    }
}
