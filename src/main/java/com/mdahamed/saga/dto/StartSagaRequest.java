package com.mdahamed.saga.dto;

import jakarta.validation.constraints.NotBlank;

public record StartSagaRequest(
        @NotBlank(message = "featureName is required") String featureName,
        @NotBlank(message = "requirementText is required") String requirementText,
        boolean destructiveChange
) {
}
