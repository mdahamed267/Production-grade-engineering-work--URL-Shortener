package com.mdahamed.saga.metrics;

import com.mdahamed.saga.audit.*;
import com.mdahamed.saga.dto.MetricsResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.util.*;
import java.util.stream.Collectors;

/**
 * Reliability metrics computed from the audit log and stage_executions
 * tables - the same data an auditor would query. This is deliberately kept
 * as a read-side computation over persisted facts rather than in-memory
 * counters, so metrics survive restarts and are independently verifiable
 * against the audit trail (Micrometer counters in StageRuntimeSupport give
 * a live/streaming view of the same underlying events for dashboards).
 */
@Service
@RequiredArgsConstructor
public class MetricsService {

    private final SagaInstanceRepository sagaInstanceRepository;
    private final StageExecutionRepository stageExecutionRepository;
    private final AuditLogRepository auditLogRepository;

    @Transactional(readOnly = true)
    public MetricsResponse computeMetrics() {
        List<SagaInstance> sagas = sagaInstanceRepository.findAll();
        long total = sagas.size();
        long completed = sagas.stream().filter(s -> SagaStatus.COMPLETED.equals(s.getStatus())).count();
        long failed = sagas.stream().filter(s -> SagaStatus.FAILED.equals(s.getStatus())).count();
        long inProgress = total - completed - failed;
        double sagaSuccessRate = (completed + failed) == 0 ? 0.0 : (double) completed / (completed + failed);

        double avgLatency = sagas.stream()
                .filter(s -> SagaStatus.COMPLETED.equals(s.getStatus()))
                .mapToLong(s -> Duration.between(s.getCreatedAt(), s.getUpdatedAt()).toMillis())
                .average().orElse(0.0) / 1000.0;

        List<StageExecution> executions = stageExecutionRepository.findAll();
        long totalAttempts = executions.stream().mapToLong(e -> Math.max(e.getAttemptCount(), 1)).sum();
        long totalRetries = auditLogRepository.findByEventTypeOrderByOccurredAtDesc(StageEventTypeName.RETRY).size();
        double retryFrequency = totalAttempts == 0 ? 0.0 : (double) totalRetries / totalAttempts;

        long totalRollbacks = executions.stream().filter(e -> StageStatus.ROLLED_BACK.equals(e.getStatus())).count();
        double rollbackFrequency = executions.isEmpty() ? 0.0 : (double) totalRollbacks / executions.size();

        double avgMttr = computeAverageMttrSeconds();

        Map<String, MetricsResponse.StagePerformance> perStage = executions.stream()
                .collect(Collectors.groupingBy(StageExecution::getStageName))
                .entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> {
                    long c = e.getValue().stream().filter(x -> StageStatus.COMPLETED.equals(x.getStatus())).count();
                    long f = e.getValue().stream().filter(x -> StageStatus.FAILED.equals(x.getStatus())).count();
                    double rate = (c + f) == 0 ? 0.0 : (double) c / (c + f);
                    return new MetricsResponse.StagePerformance(c, f, rate);
                }));

        return new MetricsResponse(total, completed, failed, inProgress, sagaSuccessRate,
                totalAttempts, totalRetries, retryFrequency, totalRollbacks, rollbackFrequency,
                avgMttr, avgLatency, perStage);
    }

    /**
     * Mean time to recovery: for every (saga, stage) pair, the time between
     * a FAILED audit event and the next COMPLETED audit event for that same
     * pair (i.e. a retry loop or a re-plan that eventually succeeded).
     * Pairs that failed and never recovered are excluded (they contribute
     * to failedSagas / rollbackFrequency instead).
     */
    private double computeAverageMttrSeconds() {
        List<AuditLogEntry> all = auditLogRepository.findAllByOrderByOccurredAtDesc();
        Map<String, List<AuditLogEntry>> bySagaStage = all.stream()
                .collect(Collectors.groupingBy(e -> e.getSagaId() + "|" + e.getStageName()));

        List<Long> recoveryMillis = new ArrayList<>();
        for (List<AuditLogEntry> entries : bySagaStage.values()) {
            entries.sort(Comparator.comparing(AuditLogEntry::getOccurredAt));
            AuditLogEntry pendingFailure = null;
            for (AuditLogEntry e : entries) {
                if (StageEventTypeName.FAILED.equals(e.getEventType())) {
                    pendingFailure = e;
                } else if (StageEventTypeName.COMPLETED.equals(e.getEventType()) && pendingFailure != null) {
                    recoveryMillis.add(Duration.between(pendingFailure.getOccurredAt(), e.getOccurredAt()).toMillis());
                    pendingFailure = null;
                }
            }
        }
        return recoveryMillis.stream().mapToLong(Long::longValue).average().orElse(0.0) / 1000.0;
    }

    private static final class StageEventTypeName {
        static final String RETRY = "RETRY";
        static final String FAILED = "FAILED";
        static final String COMPLETED = "COMPLETED";
    }
}
