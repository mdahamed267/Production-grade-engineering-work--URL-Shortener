package com.mdahamed.saga.dto;

import jakarta.validation.constraints.NotBlank;

public record ApprovalDecisionRequest(
        boolean approved,
        @NotBlank(message = "decidedBy is required") String decidedBy,
        String notes
) {
}
