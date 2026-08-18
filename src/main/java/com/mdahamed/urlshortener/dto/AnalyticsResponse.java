package com.mdahamed.urlshortener.dto;

import java.time.Instant;
import java.util.List;

public record AnalyticsResponse(
        String shortCode,
        String originalUrl,
        long totalClicks,
        List<ClickEventView> recentClicks
) {
    public record ClickEventView(Instant clickedAt, String referrer, String userAgent) {
    }
}
