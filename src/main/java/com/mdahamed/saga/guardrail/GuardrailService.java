package com.mdahamed.saga.guardrail;

import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.regex.Pattern;

/**
 * Shared policy guardrail component, invoked by every stage right before it
 * would publish a success/exit-gate event. This is intentionally NOT a
 * central orchestrator: it does not decide sequencing, only vetoes an
 * individual stage's own publish when a policy is violated. Each stage
 * calls this synchronously and, on a block, publishes a GUARDRAIL_BLOCKED
 * audit record and skips its normal exit-gate publish, which naturally
 * halts the choreography (since nothing downstream is listening for a
 * GUARDRAIL_BLOCKED event).
 */
@Component
public class GuardrailService {

    private static final Pattern SECRET_PATTERN = Pattern.compile(
            "(?i)(aws_secret|secret_key|private_key|password\\s*=|api[_-]?key\\s*[:=]|-----BEGIN (RSA |EC |)PRIVATE KEY-----)"
    );

    public GuardrailResult evaluate(String stageName, String message, Map<String, Object> context) {
        GuardrailResult secretsCheck = checkNoSecrets(message, context);
        if (!secretsCheck.passed()) {
            return secretsCheck;
        }
        GuardrailResult destructiveCheck = checkDestructiveChange(stageName, context);
        if (!destructiveCheck.passed()) {
            return destructiveCheck;
        }
        return GuardrailResult.pass();
    }

    private GuardrailResult checkNoSecrets(String message, Map<String, Object> context) {
        if (message != null && SECRET_PATTERN.matcher(message).find()) {
            return GuardrailResult.block("Potential secret detected in stage message; refusing to publish");
        }
        if (context != null) {
            for (Object value : context.values()) {
                if (value instanceof String s && SECRET_PATTERN.matcher(s).find()) {
                    return GuardrailResult.block("Potential secret detected in stage context; refusing to publish");
                }
            }
        }
        return GuardrailResult.pass();
    }

    /**
     * A change flagged as destructive (e.g. a migration that drops a
     * column, a bulk-delete operation) may not pass implementation's exit
     * gate without an explicit human acknowledgement recorded in context.
     * This is the "no destructive change" change-control guardrail.
     */
    private GuardrailResult checkDestructiveChange(String stageName, Map<String, Object> context) {
        if (context == null) {
            return GuardrailResult.pass();
        }
        boolean destructive = Boolean.TRUE.equals(context.get("destructiveChange"));
        boolean acknowledged = Boolean.TRUE.equals(context.get("destructiveChangeAcknowledged"));
        if (destructive && !acknowledged && "implementation".equals(stageName)) {
            return GuardrailResult.block(
                    "Destructive change requires explicit human acknowledgement (destructiveChangeAcknowledged=true) before implementation can complete");
        }
        return GuardrailResult.pass();
    }
}
