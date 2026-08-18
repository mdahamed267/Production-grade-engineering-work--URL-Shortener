package com.mdahamed.saga.event;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

/**
 * Uniform event envelope published to every choreography topic. All stage
 * consumer/producer components share this single schema (rather than one
 * schema per topic) so the same JSON deserializer configuration works
 * everywhere - this is deliberate: topic name alone carries the meaning
 * ("what happened"), the envelope just carries the saga's identity,
 * revision and accumulated context.
 *
 * sagaId is the correlation id that threads through every event and is
 * additionally propagated as a Kafka header (see SagaHeaders) so it is
 * visible without deserializing the payload.
 */
public record StageEvent(
        UUID sagaId,
        String stageName,
        StageEventType eventType,
        int revision,
        Instant occurredAt,
        String message,
        Map<String, Object> context
) {
    public static StageEvent of(UUID sagaId, String stageName, StageEventType type, int revision,
                                 String message, Map<String, Object> context) {
        return new StageEvent(sagaId, stageName, type, revision, Instant.now(), message, context);
    }
}
