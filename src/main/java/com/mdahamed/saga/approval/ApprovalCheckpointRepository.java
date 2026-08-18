package com.mdahamed.saga.approval;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface ApprovalCheckpointRepository extends JpaRepository<ApprovalCheckpoint, Long> {

    Optional<ApprovalCheckpoint> findFirstBySagaIdAndStageNameAndStatusOrderByRequestedAtDesc(
            UUID sagaId, String stageName, String status);

    List<ApprovalCheckpoint> findBySagaId(UUID sagaId);
}
