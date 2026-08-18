package com.mdahamed.urlshortener.repository;

import com.mdahamed.urlshortener.entity.ShortUrl;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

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
    @Query("update ShortUrl s set s.clickCount = s.clickCount + 1, s.updatedAt = CURRENT_TIMESTAMP where s.id = :id")
    int incrementClickCount(@Param("id") Long id);
}
