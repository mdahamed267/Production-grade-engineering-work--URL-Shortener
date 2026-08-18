package com.mdahamed.urlshortener.ratelimit;

import com.mdahamed.urlshortener.exception.RateLimitExceededException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.web.servlet.HandlerInterceptor;

@RequiredArgsConstructor
public class RateLimitInterceptor implements HandlerInterceptor {

    private final RateLimiterService rateLimiterService;

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        String apiKey = request.getHeader("X-API-Key");
        String clientKey = (apiKey == null || apiKey.isBlank()) ? "anonymous:" + request.getRemoteAddr() : apiKey;
        if (!rateLimiterService.tryConsume(clientKey)) {
            throw new RateLimitExceededException(clientKey);
        }
        return true;
    }
}
