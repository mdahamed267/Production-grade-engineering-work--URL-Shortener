package com.mdahamed.urlshortener.controller;

import com.mdahamed.urlshortener.dto.AnalyticsResponse;
import com.mdahamed.urlshortener.dto.CreateShortUrlRequest;
import com.mdahamed.urlshortener.dto.ShortUrlResponse;
import com.mdahamed.urlshortener.service.ShortUrlService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1/short-urls")
@RequiredArgsConstructor
public class ShortUrlController {

    private final ShortUrlService shortUrlService;

    @PostMapping
    public ResponseEntity<ShortUrlResponse> create(
            @Valid @RequestBody CreateShortUrlRequest request,
            @RequestHeader(value = "X-API-Key", required = false, defaultValue = "anonymous") String apiKey,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey) {
        ShortUrlResponse response = shortUrlService.createShortUrl(request, apiKey, idempotencyKey);
        return ResponseEntity.status(HttpStatus.CREATED).body(response);
    }

    @GetMapping("/{shortCode}/analytics")
    public ResponseEntity<AnalyticsResponse> analytics(@PathVariable String shortCode) {
        return ResponseEntity.ok(shortUrlService.getAnalytics(shortCode));
    }

    @DeleteMapping("/{shortCode}")
    public ResponseEntity<Void> deactivate(
            @PathVariable String shortCode,
            @RequestHeader(value = "X-API-Key", required = false, defaultValue = "anonymous") String apiKey) {
        shortUrlService.deactivate(shortCode, apiKey);
        return ResponseEntity.noContent().build();
    }
}
