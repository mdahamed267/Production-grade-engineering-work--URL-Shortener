package com.mdahamed.saga.stage;

import com.mdahamed.saga.approval.ApprovalService;
import com.mdahamed.saga.approval.ApprovalStatus;
import com.mdahamed.saga.audit.SagaStatus;
import com.mdahamed.saga.event.SagaTopics;
import com.mdahamed.saga.event.StageEvent;
import com.mdahamed.saga.event.StageEventType;
import com.mdahamed.saga.event.StageNames;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.UUID;

/**
 * The final stage, and the system's human-approval checkpoint. On
 * documentation.completed it does NOT auto-complete: it opens an
 * ApprovalCheckpoint (status PENDING), publishes an "awaiting approval"
 * event for observability, and stops. Nothing downstream can proceed until
 * POST /api/v1/saga/{id}/approve is called - execution genuinely pauses,
 * there is no polling loop or timer driving it forward.
 *
 * On the resulting release-readiness.approved event this class re-checks
 * the ApprovalCheckpoint in the database itself (rather than trusting the
 * event blindly) before finalizing the saga - the entry gate for this
 * stage's second half.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class ReleaseReadinessStage {

    private static final String STAGE = StageNames.RELEASE_READINESS;

    private final StageRuntimeSupport support;
    private final ApprovalService approvalService;
    private final com.mdahamed.saga.approval.ApprovalCheckpointRepository approvalCheckpointRepository;

    @KafkaListener(topics = SagaTopics.DOCUMENTATION_COMPLETED, groupId = "sdlc-release-readiness")
    public void onDocumentationCompleted(StageEvent event, Acknowledgment ack) {
        try {
            if (event.eventType() != StageEventType.COMPLETED) {
                return;
            }
            requestHumanApproval(event.sagaId(), event.revision());
        } finally {
            ack.acknowledge();
        }
    }

    @KafkaListener(topics = SagaTopics.RELEASE_APPROVED, groupId = "sdlc-release-readiness")
    public void onApproved(StageEvent event, Acknowledgment ack) {
        try {
            finalizeRelease(event.sagaId(), event.revision());
        } finally {
            ack.acknowledge();
        }
    }

    @KafkaListener(topics = SagaTopics.RELEASE_REJECTED, groupId = "sdlc-release-readiness")
    public void onRejected(StageEvent event, Acknowledgment ack) {
        try {
            support.markFailed(event.sagaId(), STAGE, "Rejected by human approver: " + event.message());
        } finally {
            ack.acknowledge();
        }
    }

    private void requestHumanApproval(UUID sagaId, int revision) {
        if (support.isSafeStopped(sagaId)) {
            support.recordSafeStopHalted(sagaId, STAGE);
            return;
        }
        if (support.alreadyCompletedForRevision(sagaId, STAGE, revision)) {
            return;
        }

        support.beginAttempt(sagaId, STAGE);
        approvalService.requestApproval(sagaId, STAGE);
        support.updateSagaStatus(sagaId, SagaStatus.AWAITING_APPROVAL, STAGE);

        support.publisher().publish(SagaTopics.RELEASE_AWAITING_APPROVAL,
                StageEvent.of(sagaId, STAGE, StageEventType.AWAITING_APPROVAL, revision,
                        "Release readiness requires human approval", Map.of()));
    }

    private void finalizeRelease(UUID sagaId, int revision) {
        boolean actuallyApproved = approvalCheckpointRepository
                .findFirstBySagaIdAndStageNameAndStatusOrderByRequestedAtDesc(sagaId, STAGE, ApprovalStatus.APPROVED)
                .isPresent();
        if (!actuallyApproved) {
            log.warn("Received release-approved event for saga {} but no APPROVED checkpoint found in DB; ignoring", sagaId);
            return;
        }
        if (support.isSafeStopped(sagaId)) {
            support.recordSafeStopHalted(sagaId, STAGE);
            return;
        }

        support.markCompleted(sagaId, STAGE, revision);
        support.updateSagaStatus(sagaId, SagaStatus.COMPLETED, STAGE);

        support.publisher().publish(SagaTopics.SAGA_COMPLETED,
                StageEvent.of(sagaId, STAGE, StageEventType.COMPLETED, revision,
                        "Saga completed and released", Map.of()));
    }
}
