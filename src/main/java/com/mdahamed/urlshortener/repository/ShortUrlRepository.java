package com.mdahamed.urlshortener.repository;

import com.mdahamed.urlshortener.entity.ShortUrl;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.Optional;

public interface ShortUrlRepository extends JpaRepository<ShortUrl, Long> {

    Optional<ShortUrl> findByShortCode(String shortCode);

    boolean existsByShortCode(String shortCode);

    /**
     * Atomic increment of the denormalized click_count column, used as a
     * belt-and-suspenders re-sync in addition to updating the in-memory
     * entity field, so the summary count can never drift under concurrent
     * clicks even without loading/locking the row.
     */
    @Modifying
    @Query("update ShortUrl s set s.clickCount = s.clickCount + 1, s.updatedAt = :now where s.id = :id")
    int incrementClickCount(@Param("id") Long id, @Param("now") Instant now);

    /**
     * Explicit bulk UPDATE (not relying on entity dirty-checking/flush
     * timing) that assigns the final short_code once the auto-generated id
     * is known. Executes immediately against the DB rather than waiting on
     * the persistence context's own flush cycle, avoiding a subtle
     * ordering hazard where Hibernate's id-generation flush behavior can
     * otherwise capture a still-null short_code in the original INSERT.
     */
    @Modifying
    @Query("update ShortUrl s set s.shortCode = :code, s.updatedAt = :now where s.id = :id")
    int assignShortCode(@Param("id") Long id, @Param("code") String code, @Param("now") Instant now);
}
