package com.mdahamed.saga.audit;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mdahamed.saga.event.StageEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.Map;

/**
 * Audit-grade observability: every event this system produces or reacts to
 * - whether or not it results in a Kafka publish - is written here with its
 * full payload and headers. This table (queryable via
 * SagaObservabilityController) is what makes a choreography without a
 * central coordinator debuggable: you reconstruct "what happened, in what
 * order, for saga X" purely from these rows.
 *
 * REQUIRES_NEW so an audit write for a FAILED/ROLLBACK outcome survives
 * even if the caller's own transaction subsequently rolls back.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class AuditService {

    private final AuditLogRepository auditLogRepository;
    private final ObjectMapper objectMapper;

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void record(String topic, StageEvent event, Map<String, String> headers, String outcome) {
        try {
            AuditLogEntry entry = new AuditLogEntry();
            entry.setSagaId(event.sagaId());
            entry.setStageName(event.stageName());
            entry.setEventType(event.eventType().name());
            entry.setTopic(topic);
            entry.setOutcome(outcome);
            entry.setPayload(objectMapper.writeValueAsString(event));
            entry.setHeaders(objectMapper.writeValueAsString(headers));
            entry.setOccurredAt(event.occurredAt());
            auditLogRepository.save(entry);
        } catch (Exception e) {
            // Audit logging must never break the choreography itself.
            log.error("Failed to persist audit log entry for saga {} stage {}: {}",
                    event.sagaId(), event.stageName(), e.getMessage());
        }
    }
}
