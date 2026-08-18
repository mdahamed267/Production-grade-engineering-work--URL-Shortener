package com.mdahamed.saga.dto;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record SagaStatusResponse(
        UUID sagaId,
        String featureName,
        String requirementText,
        String status,
        String currentStage,
        boolean safeStop,
        Object context,
        Instant createdAt,
        Instant updatedAt,
        List<StageExecutionView> stages,
        List<ApprovalView> approvals
) {
    public record StageExecutionView(String stageName, String status, int attemptCount,
                                      String lastError, Instant startedAt, Instant completedAt) {
    }

    public record ApprovalView(String stageName, String status, Instant requestedAt,
                                Instant decidedAt, String decidedBy, String notes) {
    }
}
