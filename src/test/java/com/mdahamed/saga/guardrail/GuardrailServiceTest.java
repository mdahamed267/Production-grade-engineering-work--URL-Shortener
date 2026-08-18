package com.mdahamed.saga.guardrail;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class GuardrailServiceTest {

    private final GuardrailService guardrailService = new GuardrailService();

    @Test
    void passesForOrdinaryContent() {
        GuardrailResult result = guardrailService.evaluate("implementation", "normal message",
                Map.of("filesChanged", "Foo.java"));
        assertThat(result.passed()).isTrue();
    }

    @Test
    void blocksWhenMessageContainsApiKeyPattern() {
        GuardrailResult result = guardrailService.evaluate("implementation",
                "committed api_key=sk_live_12345 by accident", Map.of());
        assertThat(result.passed()).isFalse();
        assertThat(result.reason()).containsIgnoringCase("secret");
    }

    @Test
    void blocksWhenContextValueContainsPrivateKeyMarker() {
        GuardrailResult result = guardrailService.evaluate("design", null,
                Map.of("snippet", "-----BEGIN RSA PRIVATE KEY-----"));
        assertThat(result.passed()).isFalse();
    }

    @Test
    void blocksUnacknowledgedDestructiveChangeAtImplementation() {
        GuardrailResult result = guardrailService.evaluate("implementation", null,
                Map.of("destructiveChange", true));
        assertThat(result.passed()).isFalse();
        assertThat(result.reason()).containsIgnoringCase("destructive");
    }

    @Test
    void allowsAcknowledgedDestructiveChange() {
        GuardrailResult result = guardrailService.evaluate("implementation", null,
                Map.of("destructiveChange", true, "destructiveChangeAcknowledged", true));
        assertThat(result.passed()).isTrue();
    }

    @Test
    void destructiveFlagIsIgnoredOutsideImplementationStage() {
        GuardrailResult result = guardrailService.evaluate("design", null,
                Map.of("destructiveChange", true));
        assertThat(result.passed()).isTrue();
    }
}
