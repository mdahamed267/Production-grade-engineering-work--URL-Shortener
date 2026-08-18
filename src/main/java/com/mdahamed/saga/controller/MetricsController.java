package com.mdahamed.saga.controller;

import com.mdahamed.saga.dto.MetricsResponse;
import com.mdahamed.saga.metrics.MetricsService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/saga")
@RequiredArgsConstructor
public class MetricsController {

    private final MetricsService metricsService;

    @GetMapping("/metrics")
    public ResponseEntity<MetricsResponse> metrics() {
        return ResponseEntity.ok(metricsService.computeMetrics());
    }
}
