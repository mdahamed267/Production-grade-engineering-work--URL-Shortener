package com.mdahamed.urlshortener.controller;

import com.mdahamed.urlshortener.analytics.ClickAnalyticsService;
import com.mdahamed.urlshortener.entity.ShortUrl;
import com.mdahamed.urlshortener.service.ShortUrlService;
import jakarta.servlet.http.HttpServletRequest;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

import java.net.URI;
import java.security.MessageDigest;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;

@RestController
@RequiredArgsConstructor
public class RedirectController {

    private final ShortUrlService shortUrlService;
    private final ClickAnalyticsService clickAnalyticsService;

    // Base62(sequenceValue) is a single character for ids 0-61, so the
    // minimum length here must allow that - only the upper bound (64) is a
    // real constraint (matches short_urls.short_code column width).
    @GetMapping("/{shortCode:[A-Za-z0-9_-]{1,64}}")
    public ResponseEntity<Void> redirect(@PathVariable String shortCode, HttpServletRequest request) {
        // Cache-aside read: findActiveByShortCode is @Cacheable, so most
        // redirects never touch the database.
        ShortUrl entity = shortUrlService.findActiveByShortCode(shortCode);

        // Fire-and-forget: analytics recording happens on a separate
        // executor and must never add latency to the redirect response.
        clickAnalyticsService.recordClickAsync(
                entity.getId(),
                request.getHeader("Referer"),
                request.getHeader("User-Agent"),
                hashIp(request.getRemoteAddr())
        );

        return ResponseEntity.status(HttpStatus.FOUND)
                .location(URI.create(entity.getOriginalUrl()))
                .header(HttpHeaders.CACHE_CONTROL, "no-store")
                .build();
    }

    private String hashIp(String ip) {
        if (ip == null) {
            return null;
        }
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(ip.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash, 0, 8);
        } catch (Exception e) {
            return null;
        }
    }
}
