package com.mdahamed.saga.audit;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.UUID;

public interface AuditLogRepository extends JpaRepository<AuditLogEntry, Long> {

    List<AuditLogEntry> findBySagaIdOrderByOccurredAtAsc(UUID sagaId);

    List<AuditLogEntry> findAllByOrderByOccurredAtDesc();

    List<AuditLogEntry> findByEventTypeOrderByOccurredAtDesc(String eventType);
}
