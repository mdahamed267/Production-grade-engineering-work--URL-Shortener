package com.mdahamed.saga.approval;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mdahamed.saga.audit.SagaInstanceRepository;
import com.mdahamed.saga.event.SagaEventPublisher;
import com.mdahamed.saga.event.SagaTopics;
import com.mdahamed.saga.event.StageEvent;
import com.mdahamed.saga.event.StageEventType;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

/**
 * Backs the human-approval checkpoint. This is intentionally the ONLY place
 * in the system where a human decision turns directly into a Kafka event -
 * everything else is machine choreography. It is not a central
 * orchestrator: it does not decide sequencing for the rest of the pipeline,
 * it just represents the human's decision on the release-readiness gate as
 * an event, exactly like every other stage represents its own decision.
 */
@Service
@RequiredArgsConstructor
public class ApprovalService {

    private final ApprovalCheckpointRepository approvalCheckpointRepository;
    private final SagaInstanceRepository sagaInstanceRepository;
    private final SagaEventPublisher publisher;
    private final ObjectMapper objectMapper;

    @Transactional
    public ApprovalCheckpoint requestApproval(UUID sagaId, String stageName) {
        ApprovalCheckpoint checkpoint = new ApprovalCheckpoint();
        checkpoint.setSagaId(sagaId);
        checkpoint.setStageName(stageName);
        checkpoint.setStatus(ApprovalStatus.PENDING);
        checkpoint.setRequestedAt(Instant.now());
        return approvalCheckpointRepository.save(checkpoint);
    }

    @Transactional
    public ApprovalCheckpoint decide(UUID sagaId, String stageName, boolean approved, String decidedBy, String notes) {
        ApprovalCheckpoint checkpoint = approvalCheckpointRepository
                .findFirstBySagaIdAndStageNameAndStatusOrderByRequestedAtDesc(sagaId, stageName, ApprovalStatus.PENDING)
                .orElseThrow(() -> new IllegalStateException(
                        "No pending approval checkpoint for saga " + sagaId + " stage " + stageName));

        checkpoint.setStatus(approved ? ApprovalStatus.APPROVED : ApprovalStatus.REJECTED);
        checkpoint.setDecidedAt(Instant.now());
        checkpoint.setDecidedBy(decidedBy);
        checkpoint.setNotes(notes);
        approvalCheckpointRepository.save(checkpoint);

        int revision = currentRevision(sagaId);
        String topic = approved ? SagaTopics.RELEASE_APPROVED : SagaTopics.RELEASE_REJECTED;
        StageEventType type = approved ? StageEventType.APPROVED : StageEventType.REJECTED;
        publisher.publish(topic, StageEvent.of(sagaId, stageName, type, revision,
                "Decision by " + decidedBy + ": " + notes, Map.of()));

        return checkpoint;
    }

    private int currentRevision(UUID sagaId) {
        return sagaInstanceRepository.findById(sagaId)
                .map(saga -> {
                    try {
                        Map<String, Object> ctx = objectMapper.readValue(saga.getContext(), new TypeReference<Map<String, Object>>() {
                        });
                        Object rev = ctx.get("revision");
                        return rev instanceof Number n ? n.intValue() : 0;
                    } catch (Exception e) {
                        return 0;
                    }
                })
                .orElse(0);
    }
}
