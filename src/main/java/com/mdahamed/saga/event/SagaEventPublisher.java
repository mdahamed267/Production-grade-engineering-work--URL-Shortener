package com.mdahamed.saga.event;

import com.mdahamed.saga.audit.AuditService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Every stage component publishes exit-gate / completion / failure /
 * rollback events exclusively through this class. It:
 *  - stamps the standard correlation headers (SagaHeaders) on every record,
 *  - keys every record by sagaId so all events for one saga land on the
 *    same partition and are strictly ordered,
 *  - writes an audit_log row synchronously before returning, so an event
 *    is never "in flight" without a corresponding audit trail entry.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class SagaEventPublisher {

    private final KafkaTemplate<String, StageEvent> kafkaTemplate;
    private final AuditService auditService;

    public void publish(String topic, StageEvent event) {
        Map<String, String> headerMap = new LinkedHashMap<>();
        headerMap.put(SagaHeaders.SAGA_ID, event.sagaId().toString());
        headerMap.put(SagaHeaders.STAGE_NAME, event.stageName());
        headerMap.put(SagaHeaders.EVENT_TYPE, event.eventType().name());
        headerMap.put(SagaHeaders.REVISION, String.valueOf(event.revision()));

        ProducerRecord<String, StageEvent> record = new ProducerRecord<>(topic, event.sagaId().toString(), event);
        headerMap.forEach((k, v) -> record.headers().add(new RecordHeader(k, v.getBytes(StandardCharsets.UTF_8))));

        auditService.record(topic, event, headerMap, event.eventType().name());

        kafkaTemplate.send(record).whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to publish {} to topic {} for saga {}: {}",
                        event.eventType(), topic, event.sagaId(), ex.getMessage());
            } else {
                log.debug("Published {} to topic {} partition {} offset {} for saga {}",
                        event.eventType(), topic,
                        result.getRecordMetadata().partition(), result.getRecordMetadata().offset(), event.sagaId());
            }
        });
    }
}
