package com.mdahamed.saga.audit;

import com.fasterxml.jackson.annotation.JsonIgnore;
import jakarta.persistence.*;
import lombok.Getter;
import lombok.Setter;
import org.springframework.data.domain.Persistable;

import java.time.Instant;
import java.util.UUID;

/**
 * Root record for one saga (one run of the choreographed SDLC pipeline).
 *
 * IMPORTANT: sagaId is application-generated (UUID.randomUUID() at saga
 * start), not a DB sequence value - so this is exactly the "client-supplied
 * @Id" scenario that trips up Spring Data JPA's default isNew() detection.
 * Without implementing Persistable, the first repository.save() on a brand
 * new instance (id already non-null because we set it ourselves) would be
 * treated as an update-of-existing-row by SimpleJpaRepository and could
 * silently no-op instead of inserting. isNew() here is driven by an
 * explicit @Transient flag toggled by @PrePersist/@PostLoad, which is the
 * standard, safe fix for this pitfall.
 */
@Entity
@Table(name = "saga_instances")
@Getter
@Setter
public class SagaInstance implements Persistable<UUID> {

    @Id
    @Column(name = "saga_id")
    private UUID sagaId;

    @Column(name = "feature_name", nullable = false)
    private String featureName;

    @Column(name = "requirement_text", nullable = false, columnDefinition = "TEXT")
    private String requirementText;

    @Column(name = "status", nullable = false)
    private String status;

    @Column(name = "current_stage")
    private String currentStage;

    @Column(name = "safe_stop", nullable = false)
    private boolean safeStop;

    @Column(name = "context", nullable = false, columnDefinition = "TEXT")
    private String context;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    @Transient
    private boolean isNew = true;

    @Override
    @JsonIgnore
    public UUID getId() {
        return sagaId;
    }

    @Override
    @JsonIgnore
    public boolean isNew() {
        return isNew;
    }

    @PrePersist
    void onCreate() {
        Instant now = Instant.now();
        this.createdAt = now;
        this.updatedAt = now;
    }

    @PreUpdate
    void onUpdate() {
        this.updatedAt = Instant.now();
    }

    @PostPersist
    @PostLoad
    void markNotNew() {
        this.isNew = false;
    }
}
