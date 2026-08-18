package com.mdahamed.urlshortener.analytics;

import com.mdahamed.urlshortener.entity.ClickEvent;
import com.mdahamed.urlshortener.repository.ClickEventRepository;
import com.mdahamed.urlshortener.repository.ShortUrlRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

/**
 * Records a click asynchronously off the redirect request path.
 *
 * The click_count column on short_urls is a denormalized summary field.
 * Every write path that inserts a click_events row (this one) MUST also
 * re-sync that summary column in the same transaction via the atomic
 * incrementClickCount UPDATE - it is not enough to bump an in-memory
 * counter on a detached/cached entity and forget to persist it.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class ClickAnalyticsService {

    private final ClickEventRepository clickEventRepository;
    private final ShortUrlRepository shortUrlRepository;

    @Async("analyticsExecutor")
    @Transactional
    public void recordClickAsync(Long shortUrlId, String referrer, String userAgent, String ipHash) {
        try {
            ClickEvent event = ClickEvent.builder()
                    .shortUrlId(shortUrlId)
                    .clickedAt(Instant.now())
                    .referrer(referrer)
                    .userAgent(userAgent)
                    .ipHash(ipHash)
                    .build();
            clickEventRepository.save(event);
            // Re-sync the denormalized summary column on the persisted record.
            shortUrlRepository.incrementClickCount(shortUrlId, Instant.now());
        } catch (Exception ex) {
            // Analytics is best-effort: never let a failure here surface to
            // the redirect caller, but do log it for observability.
            log.warn("Failed to record click analytics for shortUrlId={}: {}", shortUrlId, ex.getMessage());
        }
    }
}
