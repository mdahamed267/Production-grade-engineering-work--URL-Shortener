package com.mdahamed.saga.choreography;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Proves the choreography is actually wired end to end through a real
 * (embedded) Kafka broker - not just that each stage class compiles and
 * unit-tests in isolation. This is exactly the class of bug ("nothing
 * happens" from a missed topic/consumer-group wiring) that unit tests of
 * individual consumers cannot catch.
 */
@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 1, controlledShutdown = true)
class SagaChoreographyIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void happyPath_flowsThroughEveryStageToAwaitingApprovalThenCompletes() throws Exception {
        String startBody = """
                {"featureName": "bulk-import-urls", "requirementText": "Allow uploading a CSV of URLs to shorten in bulk.", "destructiveChange": false}
                """;

        String startResponse = mockMvc.perform(post("/api/v1/saga/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(startBody))
                .andExpect(status().isAccepted())
                .andReturn().getResponse().getContentAsString();

        String sagaId = objectMapper.readTree(startResponse).get("sagaId").asText();

        // Choreography should run requirements-analysis -> design ->
        // (implementation || test-generation) -> integration-aggregator ->
        // testing -> documentation -> release-readiness (awaiting approval)
        // entirely on its own, driven only by topic subscriptions.
        await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(300)).untilAsserted(() -> {
            JsonNode status = fetchStatus(sagaId);
            assertThat(status.get("status").asText()).isEqualTo("AWAITING_APPROVAL");
        });

        JsonNode statusBeforeApproval = fetchStatus(sagaId);
        var stageNames = statusBeforeApproval.get("stages").findValuesAsText("stageName");
        assertThat(stageNames).contains(
                "requirements-analysis", "design", "implementation", "test-generation",
                "integration-aggregator", "testing", "documentation", "release-readiness");

        for (JsonNode stage : statusBeforeApproval.get("stages")) {
            if (!"release-readiness".equals(stage.get("stageName").asText())) {
                assertThat(stage.get("status").asText())
                        .as("stage %s should be COMPLETED", stage.get("stageName").asText())
                        .isEqualTo("COMPLETED");
            }
        }

        String approveBody = """
                {"approved": true, "decidedBy": "test-approver", "notes": "looks good"}
                """;
        mockMvc.perform(post("/api/v1/saga/" + sagaId + "/approve")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(approveBody))
                .andExpect(status().isOk());

        await().atMost(Duration.ofSeconds(15)).pollInterval(Duration.ofMillis(300)).untilAsserted(() -> {
            JsonNode status = fetchStatus(sagaId);
            assertThat(status.get("status").asText()).isEqualTo("COMPLETED");
        });
    }

    @Test
    void destructiveChangeWithoutAcknowledgement_isHaltedByGuardrailAtImplementation() throws Exception {
        String startBody = """
                {"featureName": "drop-legacy-table", "requirementText": "Drop the deprecated clicks table.", "destructiveChange": true}
                """;

        String startResponse = mockMvc.perform(post("/api/v1/saga/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(startBody))
                .andExpect(status().isAccepted())
                .andReturn().getResponse().getContentAsString();

        String sagaId = objectMapper.readTree(startResponse).get("sagaId").asText();

        await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(300)).untilAsserted(() -> {
            JsonNode status = fetchStatus(sagaId);
            var implementationStage = findStage(status, "implementation");
            assertThat(implementationStage).isNotNull();
            assertThat(implementationStage.get("status").asText()).isEqualTo("FAILED");
        });

        // Choreography must not have progressed past the blocked gate.
        JsonNode status = fetchStatus(sagaId);
        var testingStage = findStage(status, "testing");
        assertThat(testingStage).isNull();
    }

    private JsonNode fetchStatus(String sagaId) throws Exception {
        String response = mockMvc.perform(get("/api/v1/saga/" + sagaId + "/status"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        return objectMapper.readTree(response);
    }

    private JsonNode findStage(JsonNode statusNode, String stageName) {
        for (JsonNode stage : statusNode.get("stages")) {
            if (stageName.equals(stage.get("stageName").asText())) {
                return stage;
            }
        }
        return null;
    }
}
