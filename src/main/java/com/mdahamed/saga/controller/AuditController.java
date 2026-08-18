package com.mdahamed.saga.controller;

import com.mdahamed.saga.audit.AuditLogEntry;
import com.mdahamed.saga.audit.AuditLogRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.UUID;

/**
 * Audit-grade observability endpoint: every event, full payload and
 * headers, queryable per saga or overall. This is how you reconstruct
 * "what happened, in what order" for a choreography with no central
 * coordinator.
 */
@RestController
@RequestMapping("/api/v1/saga")
@RequiredArgsConstructor
public class AuditController {

    private final AuditLogRepository auditLogRepository;

    @GetMapping("/{sagaId}/audit-trail")
    public ResponseEntity<List<AuditLogEntry>> auditTrail(@PathVariable UUID sagaId) {
        return ResponseEntity.ok(auditLogRepository.findBySagaIdOrderByOccurredAtAsc(sagaId));
    }

    @GetMapping("/audit-log")
    public ResponseEntity<List<AuditLogEntry>> allAuditLog() {
        return ResponseEntity.ok(auditLogRepository.findAllByOrderByOccurredAtDesc());
    }
}
