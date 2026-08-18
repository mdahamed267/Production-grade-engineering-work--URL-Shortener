package com.mdahamed.urlshortener.config;

import org.springframework.cache.annotation.EnableCaching;
import org.springframework.context.annotation.Configuration;

/**
 * Enables Spring's cache abstraction, backed by Caffeine (configured via
 * spring.cache.caffeine.spec in application.yml). Used cache-aside style
 * for redirect lookups: read-through on GET /{shortCode}, explicit evict on
 * any mutation (deactivate/update) so a cached entry can never outlive the
 * row it was read from.
 */
@Configuration
@EnableCaching
public class CacheConfig {

    public static final String SHORT_URL_CACHE = "shortUrlByCode";
}
