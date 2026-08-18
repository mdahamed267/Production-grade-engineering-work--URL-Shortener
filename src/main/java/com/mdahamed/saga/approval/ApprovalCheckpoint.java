package com.mdahamed.saga.approval;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.Setter;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "approval_checkpoints")
@Getter
@Setter
public class ApprovalCheckpoint {

    @Id
    @GeneratedValue(strategy = GenerationType.SEQUENCE, generator = "approval_checkpoints_seq")
    @SequenceGenerator(name = "approval_checkpoints_seq", sequenceName = "approval_checkpoints_id_seq", allocationSize = 1)
    private Long id;

    @Column(name = "saga_id", nullable = false)
    private UUID sagaId;

    @Column(name = "stage_name", nullable = false)
    private String stageName;

    @Column(name = "status", nullable = false)
    private String status;

    @Column(name = "requested_at", nullable = false)
    private Instant requestedAt;

    @Column(name = "decided_at")
    private Instant decidedAt;

    @Column(name = "decided_by")
    private String decidedBy;

    @Column(name = "notes", columnDefinition = "TEXT")
    private String notes;
}
