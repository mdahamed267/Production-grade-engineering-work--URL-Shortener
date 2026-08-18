package com.mdahamed.saga.event;

/**
 * Kafka header names used to carry the saga correlation id and stage
 * lineage alongside every event payload, so audit tooling (and humans
 * using a Kafka console consumer) can see "what saga / what stage / caused
 * by what" without deserializing the JSON body.
 */
public final class SagaHeaders {
    private SagaHeaders() {
    }

    public static final String SAGA_ID = "X-Saga-Id";
    public static final String STAGE_NAME = "X-Stage-Name";
    public static final String EVENT_TYPE = "X-Event-Type";
    public static final String CAUSATION_STAGE = "X-Causation-Stage";
    public static final String REVISION = "X-Revision";
}
