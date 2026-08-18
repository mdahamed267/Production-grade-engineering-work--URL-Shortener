package com.mdahamed.urlshortener.config;

import com.mdahamed.urlshortener.ratelimit.RateLimitInterceptor;
import com.mdahamed.urlshortener.ratelimit.RateLimiterService;
import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

@Configuration
@RequiredArgsConstructor
public class WebConfig implements WebMvcConfigurer {

    private final RateLimiterService rateLimiterService;

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        // Scoped to the shortener's own client-facing API, not the saga
        // orchestration/observability endpoints (status polling, audit
        // trail, metrics) which are internal tooling, not the rate-limited
        // product surface.
        registry.addInterceptor(new RateLimitInterceptor(rateLimiterService))
                .addPathPatterns("/api/v1/short-urls/**");
    }
}
