package com.mdahamed.urlshortener.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Future;

import java.time.Instant;

public record CreateShortUrlRequest(
        @NotBlank(message = "originalUrl is required")
        @Pattern(regexp = "^(https?)://.+", message = "originalUrl must be an absolute http(s) URL")
        String originalUrl,

        @Pattern(regexp = "^[A-Za-z0-9_-]{3,32}$", message = "customAlias must be 3-32 alphanumeric/-/_ characters")
        String customAlias,

        @Future(message = "expiresAt must be in the future")
        Instant expiresAt
) {
}
