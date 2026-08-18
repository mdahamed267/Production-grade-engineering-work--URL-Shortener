package com.mdahamed.saga.guardrail;

public record GuardrailResult(boolean passed, String reason) {
    public static GuardrailResult pass() {
        return new GuardrailResult(true, null);
    }

    public static GuardrailResult block(String reason) {
        return new GuardrailResult(false, reason);
    }
}
