package com.mdahamed.urlshortener.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mdahamed.urlshortener.config.CacheConfig;
import com.mdahamed.urlshortener.dto.AnalyticsResponse;
import com.mdahamed.urlshortener.dto.CreateShortUrlRequest;
import com.mdahamed.urlshortener.dto.ShortUrlResponse;
import com.mdahamed.urlshortener.entity.ClickEvent;
import com.mdahamed.urlshortener.entity.IdempotencyRecord;
import com.mdahamed.urlshortener.entity.ShortUrl;
import com.mdahamed.urlshortener.exception.AliasAlreadyExistsException;
import com.mdahamed.urlshortener.exception.ShortUrlNotFoundException;
import com.mdahamed.urlshortener.repository.ClickEventRepository;
import com.mdahamed.urlshortener.repository.IdempotencyRecordRepository;
import com.mdahamed.urlshortener.repository.ShortUrlRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Optional;

@Service
@RequiredArgsConstructor
@Slf4j
public class ShortUrlService {

    private final ShortUrlRepository shortUrlRepository;
    private final ClickEventRepository clickEventRepository;
    private final IdempotencyRecordRepository idempotencyRecordRepository;
    private final ObjectMapper objectMapper;

    @Value("${app.base-url}")
    private String baseUrl;

    @Transactional
    public ShortUrlResponse createShortUrl(CreateShortUrlRequest request, String ownerApiKey, String idempotencyKey) {
        if (idempotencyKey != null && !idempotencyKey.isBlank()) {
            Optional<IdempotencyRecord> replay = idempotencyRecordRepository.findByIdempotencyKey(idempotencyKey);
            if (replay.isPresent()) {
                log.info("Replaying response for idempotency key {}", idempotencyKey);
                return readResponse(replay.get().getResponseBody());
            }
        }

        String alias = request.customAlias();
        if (alias != null && shortUrlRepository.existsByShortCode(alias)) {
            throw new AliasAlreadyExistsException(alias);
        }

        ShortUrl entity = new ShortUrl();
        entity.setOriginalUrl(request.originalUrl());
        entity.setOwnerApiKey(ownerApiKey);
        entity.setExpiresAt(request.expiresAt());
        entity.setCustomAlias(alias != null);
        entity.setActive(true);

        if (alias != null) {
            // The final short_code is already known (the alias itself),
            // so it can be set before this entity is ever persisted -
            // a single INSERT carries the correct value, no ambiguity.
            entity.setShortCode(alias);
        }

        try {
            // Explicit flush (not a bare save()) so the physical INSERT
            // happens now, inside this method: a unique-constraint race on
            // short_code is caught here rather than surfacing later at
            // transaction-commit time, after the caller already got a
            // (wrong) response. For the auto-generated-code path this also
            // guarantees the id-assigning INSERT has actually landed
            // before we issue the follow-up UPDATE below.
            shortUrlRepository.saveAndFlush(entity);
        } catch (DataIntegrityViolationException ex) {
            throw new AliasAlreadyExistsException(alias);
        }

        String shortCode = alias;
        if (alias == null) {
            // Auto-generated codes can only be computed from the
            // DB-assigned id, which is only known after the row exists -
            // hence a follow-up explicit UPDATE rather than mutating the
            // already-flushed entity and hoping a later flush picks it up.
            Long id = entity.getId();
            shortCode = Base62Encoder.encode(id);
            try {
                shortUrlRepository.assignShortCode(id, shortCode, java.time.Instant.now());
            } catch (DataIntegrityViolationException ex) {
                throw new AliasAlreadyExistsException(shortCode);
            }
            entity.setShortCode(shortCode);
        }

        ShortUrlResponse response = ShortUrlResponse.from(entity, baseUrl);

        if (idempotencyKey != null && !idempotencyKey.isBlank()) {
            persistIdempotencyRecord(idempotencyKey, response);
        }

        return response;
    }

    @Cacheable(value = CacheConfig.SHORT_URL_CACHE, key = "#shortCode", unless = "#result == null")
    public ShortUrl findActiveByShortCode(String shortCode) {
        ShortUrl entity = shortUrlRepository.findByShortCode(shortCode)
                .orElseThrow(() -> new ShortUrlNotFoundException(shortCode));
        if (!entity.isActive() || entity.isExpired()) {
            throw new ShortUrlNotFoundException(shortCode);
        }
        return entity;
    }

    @Transactional(readOnly = true)
    public AnalyticsResponse getAnalytics(String shortCode) {
        ShortUrl entity = shortUrlRepository.findByShortCode(shortCode)
                .orElseThrow(() -> new ShortUrlNotFoundException(shortCode));
        List<ClickEvent> recent = clickEventRepository.findByShortUrlIdOrderByClickedAtDesc(entity.getId());
        List<AnalyticsResponse.ClickEventView> views = recent.stream()
                .limit(50)
                .map(e -> new AnalyticsResponse.ClickEventView(e.getClickedAt(), e.getReferrer(), e.getUserAgent()))
                .toList();
        return new AnalyticsResponse(entity.getShortCode(), entity.getOriginalUrl(), entity.getClickCount(), views);
    }

    @Transactional
    @CacheEvict(value = CacheConfig.SHORT_URL_CACHE, key = "#shortCode")
    public void deactivate(String shortCode, String requesterApiKey) {
        ShortUrl entity = shortUrlRepository.findByShortCode(shortCode)
                .orElseThrow(() -> new ShortUrlNotFoundException(shortCode));
        entity.setActive(false);
        shortUrlRepository.save(entity);
    }

    private void persistIdempotencyRecord(String key, ShortUrlResponse response) {
        try {
            IdempotencyRecord record = new IdempotencyRecord();
            record.setIdempotencyKey(key);
            record.setRequestHash(Integer.toHexString(response.originalUrl().hashCode()));
            record.setResponseBody(writeResponse(response));
            record.setResponseStatus(201);
            idempotencyRecordRepository.save(record);
        } catch (DataIntegrityViolationException ex) {
            // Concurrent request with the same idempotency key already
            // recorded its result first; that's fine, both responses match.
            log.debug("Idempotency key {} already recorded concurrently", key);
        }
    }

    private String writeResponse(ShortUrlResponse response) {
        try {
            return objectMapper.writeValueAsString(response);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to serialize idempotent response", e);
        }
    }

    private ShortUrlResponse readResponse(String json) {
        try {
            return objectMapper.readValue(json, ShortUrlResponse.class);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to deserialize stored idempotent response", e);
        }
    }
}
