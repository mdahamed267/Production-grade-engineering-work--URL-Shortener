package com.mdahamed.saga.audit;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface StageExecutionRepository extends JpaRepository<StageExecution, Long> {

    Optional<StageExecution> findBySagaIdAndStageName(UUID sagaId, String stageName);

    List<StageExecution> findBySagaId(UUID sagaId);

    List<StageExecution> findByStatus(String status);
}
