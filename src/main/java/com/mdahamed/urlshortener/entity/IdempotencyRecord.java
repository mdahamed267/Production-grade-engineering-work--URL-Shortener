package com.mdahamed.urlshortener.entity;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.Setter;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * Stores the outcome of a prior request made with a given Idempotency-Key
 * header so retried create-short-url requests replay the original response
 * instead of creating a duplicate resource.
 *
 * Note the primary key here is a DB-generated surrogate id, NOT the
 * client-supplied idempotency key itself. The idempotency key is stored as
 * a separate unique column. This is deliberate: if the idempotency key were
 * used as the @Id, it would be a client-supplied identifier and would hit
 * the classic Spring Data JPA merge-vs-persist pitfall (save() silently
 * issuing an UPDATE against a row that doesn't exist yet) unless the entity
 * implemented Persistable. Using a generated surrogate key sidesteps that
 * failure mode entirely.
 */
@Entity
@Table(name = "idempotency_records")
@Getter
@Setter
@NoArgsConstructor
public class IdempotencyRecord {

    @Id
    @GeneratedValue(strategy = GenerationType.SEQUENCE, generator = "idempotency_records_seq")
    @SequenceGenerator(name = "idempotency_records_seq", sequenceName = "idempotency_records_id_seq", allocationSize = 1)
    private Long id;

    @Column(name = "idempotency_key", nullable = false, unique = true)
    private String idempotencyKey;

    @Column(name = "request_hash", nullable = false)
    private String requestHash;

    @Column(name = "response_body", columnDefinition = "TEXT")
    private String responseBody;

    @Column(name = "response_status")
    private Integer responseStatus;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @PrePersist
    void onCreate() {
        this.createdAt = Instant.now();
    }
}
