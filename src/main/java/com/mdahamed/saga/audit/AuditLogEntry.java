package com.mdahamed.saga.audit;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.Setter;

import java.time.Instant;
import java.util.UUID;

/**
 * One row per event observed by the choreography - either about to be
 * published (producer side) or just consumed (consumer side). This table
 * is the audit-grade observability/traceability mechanism: it captures the
 * full payload and headers of every event, queryable via REST, and is also
 * the source data for the reliability metrics endpoint (success rate,
 * retry/rollback frequency, MTTR, end-to-end latency).
 */
@Entity
@Table(name = "audit_log")
@Getter
@Setter
public class AuditLogEntry {

    @Id
    @GeneratedValue(strategy = GenerationType.SEQUENCE, generator = "audit_log_seq")
    @SequenceGenerator(name = "audit_log_seq", sequenceName = "audit_log_id_seq", allocationSize = 1)
    private Long id;

    @Column(name = "saga_id", nullable = false)
    private UUID sagaId;

    @Column(name = "stage_name", nullable = false)
    private String stageName;

    @Column(name = "event_type", nullable = false)
    private String eventType;

    @Column(name = "topic", nullable = false)
    private String topic;

    @Column(name = "outcome", nullable = false)
    private String outcome;

    @Column(name = "payload", columnDefinition = "TEXT")
    private String payload;

    @Column(name = "headers", columnDefinition = "TEXT")
    private String headers;

    @Column(name = "occurred_at", nullable = false)
    private Instant occurredAt;
}
