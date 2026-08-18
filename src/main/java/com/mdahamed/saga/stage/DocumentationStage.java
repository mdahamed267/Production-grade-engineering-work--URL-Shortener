package com.mdahamed.saga.stage;

import com.mdahamed.saga.event.SagaTopics;
import com.mdahamed.saga.event.StageEvent;
import com.mdahamed.saga.event.StageEventType;
import com.mdahamed.saga.event.StageNames;
import com.mdahamed.saga.guardrail.GuardrailResult;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.UUID;

@Component
@RequiredArgsConstructor
@Slf4j
public class DocumentationStage {

    private static final String STAGE = StageNames.DOCUMENTATION;

    private final StageRuntimeSupport support;

    @KafkaListener(topics = SagaTopics.TESTING_COMPLETED, groupId = "sdlc-documentation")
    public void onTestingCompleted(StageEvent event, Acknowledgment ack) {
        try {
            if (event.eventType() != StageEventType.COMPLETED) {
                return;
            }
            process(event.sagaId(), event.revision(), event.context());
        } finally {
            ack.acknowledge();
        }
    }

    private void process(UUID sagaId, int revision, Map<String, Object> upstreamContext) {
        if (support.isSafeStopped(sagaId)) {
            support.recordSafeStopHalted(sagaId, STAGE);
            return;
        }
        if (support.alreadyCompletedForRevision(sagaId, STAGE, revision)) {
            return;
        }

        support.beginAttempt(sagaId, STAGE);

        try {
            Map<String, Object> docs = support.withRetry(sagaId, STAGE, () -> generateDocs(upstreamContext));
            Map<String, Object> merged = support.mergeContext(sagaId, docs);

            GuardrailResult guardrail = support.evaluateGuardrails(STAGE, null, merged);
            if (!guardrail.passed()) {
                support.recordGuardrailBlocked(sagaId, STAGE, guardrail.reason());
                return;
            }

            support.markCompleted(sagaId, STAGE, revision);

            support.publisher().publish(SagaTopics.DOCUMENTATION_COMPLETED,
                    StageEvent.of(sagaId, STAGE, StageEventType.COMPLETED, revision,
                            "Docs generated: " + docs.get("docsGenerated"), merged));
        } catch (RuntimeException ex) {
            support.markFailed(sagaId, STAGE, ex.getMessage());
        }
    }

    private Map<String, Object> generateDocs(Map<String, Object> upstreamContext) {
        Object summary = upstreamContext == null ? null : upstreamContext.get("summary");
        return Map.of(
                "docsGenerated", List.of("API reference", "changelog entry"),
                "docsNotes", "Documented against test outcome: " + summary
        );
    }
}
