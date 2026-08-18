package com.mdahamed.urlshortener.dto;

import com.mdahamed.urlshortener.entity.ShortUrl;

import java.time.Instant;

public record ShortUrlResponse(
        Long id,
        String shortCode,
        String shortUrl,
        String originalUrl,
        boolean customAlias,
        boolean active,
        long clickCount,
        Instant expiresAt,
        Instant createdAt,
        Instant updatedAt
) {
    public static ShortUrlResponse from(ShortUrl entity, String baseUrl) {
        return new ShortUrlResponse(
                entity.getId(),
                entity.getShortCode(),
                baseUrl + "/" + entity.getShortCode(),
                entity.getOriginalUrl(),
                entity.isCustomAlias(),
                entity.isActive(),
                entity.getClickCount(),
                entity.getExpiresAt(),
                entity.getCreatedAt(),
                entity.getUpdatedAt()
        );
    }
}
