package com.mdahamed.saga.stage;

import com.mdahamed.saga.audit.StageExecutionRepository;
import com.mdahamed.saga.audit.StageStatus;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

import com.mdahamed.saga.audit.StageExecution;

/**
 * Isolated in its own REQUIRES_NEW transaction so a unique-constraint race
 * on (saga_id, stage_name) - which happens for real when
 * IntegrationAggregatorStage's two listener methods fire on independent
 * consumer threads at nearly the same moment - fails and rolls back this
 * small transaction only, leaving the caller's own persistence context
 * untouched and safe to keep using.
 */
@Component
@RequiredArgsConstructor
public class StageExecutionCreator {

    private final StageExecutionRepository stageExecutionRepository;

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public StageExecution createPending(UUID sagaId, String stageName) {
        StageExecution created = new StageExecution();
        created.setSagaId(sagaId);
        created.setStageName(stageName);
        created.setStatus(StageStatus.PENDING);
        created.setAttemptCount(0);
        return stageExecutionRepository.saveAndFlush(created);
    }
}
