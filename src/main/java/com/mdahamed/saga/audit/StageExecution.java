package com.mdahamed.saga.audit;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.Setter;

import java.time.Instant;
import java.util.UUID;

/**
 * Tracks the lifecycle of one (saga, stage) pair. Primary key is a
 * DB-generated surrogate id - saga_id + stage_name is a unique business key
 * enforced by a DB constraint, not the JPA @Id, so no Persistable gymnastics
 * are needed here.
 */
@Entity
@Table(name = "stage_executions",
        uniqueConstraints = @UniqueConstraint(name = "uq_stage_executions_saga_stage", columnNames = {"saga_id", "stage_name"}))
@Getter
@Setter
public class StageExecution {

    @Id
    @GeneratedValue(strategy = GenerationType.SEQUENCE, generator = "stage_executions_seq")
    @SequenceGenerator(name = "stage_executions_seq", sequenceName = "stage_executions_id_seq", allocationSize = 1)
    private Long id;

    @Column(name = "saga_id", nullable = false)
    private UUID sagaId;

    @Column(name = "stage_name", nullable = false)
    private String stageName;

    @Column(name = "status", nullable = false)
    private String status;

    @Column(name = "attempt_count", nullable = false)
    private int attemptCount;

    /**
     * The saga revision this stage most recently COMPLETED for. Compared
     * against an incoming event's own revision (not the saga's current,
     * possibly-already-bumped, global revision counter) to decide whether
     * a given event is a duplicate delivery of already-done work or a
     * genuinely new re-plan that must be reprocessed. See
     * StageRuntimeSupport.alreadyCompletedForRevision.
     */
    @Column(name = "completed_revision", nullable = false)
    private int completedRevision = -1;

    @Column(name = "last_error", columnDefinition = "TEXT")
    private String lastError;

    @Column(name = "started_at")
    private Instant startedAt;

    @Column(name = "completed_at")
    private Instant completedAt;
}
