package com.mdahamed.saga.dto;

import java.util.UUID;

public record SagaResponse(UUID sagaId, String status, String message) {
}
