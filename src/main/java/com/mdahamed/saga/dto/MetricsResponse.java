package com.mdahamed.saga.dto;

import java.util.Map;

public record MetricsResponse(
        long totalSagas,
        long completedSagas,
        long failedSagas,
        long inProgressSagas,
        double sagaSuccessRate,
        long totalStageAttempts,
        long totalRetries,
        double retryFrequency,
        long totalRollbacks,
        double rollbackFrequency,
        double averageMttrSeconds,
        double averageEndToEndLatencySeconds,
        Map<String, StagePerformance> perStage
) {
    public record StagePerformance(long completed, long failed, double successRate) {
    }
}
