package com.mdahamed.urlshortener.entity;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.Setter;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * Core short URL record.
 *
 * The primary key is DB-generated via a real sequence (short_urls_id_seq),
 * never client-supplied. The default short code is a Base62 encoding of
 * that sequence value, computed in the service layer right after the id is
 * assigned by the SEQUENCE generator (which happens on persist(), before
 * the row is physically inserted) and set on the still-managed entity so a
 * single INSERT carries the final short_code. This deliberately avoids the
 * classic Spring Data JPA "client-supplied @Id needs Persistable" pitfall:
 * the id here is never assigned by application code, so the default
 * isNew()-via-null-id detection Spring Data uses works correctly.
 */
@Entity
@Table(name = "short_urls")
@Getter
@Setter
@NoArgsConstructor
public class ShortUrl {

    @Id
    @GeneratedValue(strategy = GenerationType.SEQUENCE, generator = "short_urls_seq")
    @SequenceGenerator(name = "short_urls_seq", sequenceName = "short_urls_id_seq", allocationSize = 1)
    private Long id;

    /**
     * Nullable at the JPA/DB level by design: for auto-generated codes the
     * value can only be computed once {@link #id} is known (a Base62
     * encoding of it), so it is assigned via an explicit UPDATE right after
     * the row is inserted, within the same transaction/request - see
     * ShortUrlService. It is never left null once a create request
     * completes.
     */
    @Column(name = "short_code", unique = true, length = 64)
    private String shortCode;

    @Column(name = "original_url", nullable = false, columnDefinition = "TEXT")
    private String originalUrl;

    @Column(name = "custom_alias", nullable = false)
    private boolean customAlias;

    @Column(name = "owner_api_key")
    private String ownerApiKey;

    @Column(name = "active", nullable = false)
    private boolean active = true;

    /**
     * Denormalized click counter for fast analytics reads without a COUNT(*)
     * over click_events. This is a summary field derived from click_events
     * rows: every mutation path that records a click MUST re-sync this field
     * on the persisted ShortUrl in the same unit of work that inserts the
     * click_event row (see ClickAnalyticsService), not just increment an
     * in-memory value and forget to persist it.
     */
    @Column(name = "click_count", nullable = false)
    private long clickCount = 0L;

    @Column(name = "expires_at")
    private Instant expiresAt;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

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

    public boolean isExpired() {
        return expiresAt != null && Instant.now().isAfter(expiresAt);
    }
}
