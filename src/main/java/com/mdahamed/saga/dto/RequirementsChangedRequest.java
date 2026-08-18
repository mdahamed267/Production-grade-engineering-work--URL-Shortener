package com.mdahamed.saga.dto;

import jakarta.validation.constraints.NotBlank;

public record RequirementsChangedRequest(
        @NotBlank(message = "updatedRequirementText is required") String updatedRequirementText
) {
}
