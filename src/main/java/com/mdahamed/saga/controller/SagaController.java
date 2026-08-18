package com.mdahamed.saga.controller;

import com.mdahamed.saga.approval.ApprovalCheckpoint;
import com.mdahamed.saga.approval.ApprovalCheckpointRepository;
import com.mdahamed.saga.audit.SagaInstance;
import com.mdahamed.saga.audit.SagaInstanceRepository;
import com.mdahamed.saga.audit.StageExecution;
import com.mdahamed.saga.audit.StageExecutionRepository;
import com.mdahamed.saga.dto.*;
import com.mdahamed.saga.lifecycle.SagaLifecycleService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Comparator;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/saga")
@RequiredArgsConstructor
public class SagaController {

    private final SagaLifecycleService lifecycleService;
    private final SagaInstanceRepository sagaInstanceRepository;
    private final StageExecutionRepository stageExecutionRepository;
    private final ApprovalCheckpointRepository approvalCheckpointRepository;

    @PostMapping("/start")
    public ResponseEntity<SagaResponse> start(@Valid @RequestBody StartSagaRequest request) {
        UUID sagaId = lifecycleService.startSaga(request.featureName(), request.requirementText(), request.destructiveChange());
        return ResponseEntity.status(HttpStatus.ACCEPTED)
                .body(new SagaResponse(sagaId, "STARTED", "Saga started; requirements-analysis stage will pick it up asynchronously"));
    }

    @PostMapping("/{sagaId}/requirements-changed")
    public ResponseEntity<SagaResponse> requirementsChanged(
            @PathVariable UUID sagaId, @Valid @RequestBody RequirementsChangedRequest request) {
        lifecycleService.requirementsChanged(sagaId, request.updatedRequirementText());
        return ResponseEntity.accepted()
                .body(new SagaResponse(sagaId, "REPLAN_TRIGGERED", "Re-planning triggered from requirements-analysis"));
    }

    @PostMapping("/{sagaId}/safe-stop")
    public ResponseEntity<SagaResponse> safeStop(@PathVariable UUID sagaId) {
        lifecycleService.setSafeStop(sagaId, true);
        return ResponseEntity.ok(new SagaResponse(sagaId, "SAFE_STOPPED", "Safe-stop flag set; in-flight stages will halt before their next action"));
    }

    @PostMapping("/{sagaId}/safe-stop/clear")
    public ResponseEntity<SagaResponse> clearSafeStop(@PathVariable UUID sagaId) {
        lifecycleService.setSafeStop(sagaId, false);
        return ResponseEntity.ok(new SagaResponse(sagaId, "SAFE_STOP_CLEARED", "Safe-stop flag cleared"));
    }

    @GetMapping("/{sagaId}/status")
    public ResponseEntity<SagaStatusResponse> status(@PathVariable UUID sagaId) {
        SagaInstance saga = sagaInstanceRepository.findById(sagaId)
                .orElseThrow(() -> new IllegalArgumentException("Unknown saga: " + sagaId));

        List<SagaStatusResponse.StageExecutionView> stages = stageExecutionRepository.findBySagaId(sagaId).stream()
                .sorted(Comparator.comparing(StageExecution::getId))
                .map(se -> new SagaStatusResponse.StageExecutionView(
                        se.getStageName(), se.getStatus(), se.getAttemptCount(), se.getLastError(),
                        se.getStartedAt(), se.getCompletedAt()))
                .toList();

        List<SagaStatusResponse.ApprovalView> approvals = approvalCheckpointRepository.findBySagaId(sagaId).stream()
                .sorted(Comparator.comparing(ApprovalCheckpoint::getId))
                .map(a -> new SagaStatusResponse.ApprovalView(
                        a.getStageName(), a.getStatus(), a.getRequestedAt(), a.getDecidedAt(), a.getDecidedBy(), a.getNotes()))
                .toList();

        Object context = parseContextOrRaw(saga.getContext());

        return ResponseEntity.ok(new SagaStatusResponse(
                saga.getSagaId(), saga.getFeatureName(), saga.getRequirementText(), saga.getStatus(),
                saga.getCurrentStage(), saga.isSafeStop(), context, saga.getCreatedAt(), saga.getUpdatedAt(),
                stages, approvals));
    }

    @GetMapping
    public ResponseEntity<List<SagaSummary>> listSagas() {
        List<SagaSummary> summaries = sagaInstanceRepository.findAll().stream()
                .sorted(Comparator.comparing(SagaInstance::getCreatedAt).reversed())
                .map(s -> new SagaSummary(s.getSagaId(), s.getFeatureName(), s.getStatus(), s.getCurrentStage(), s.getCreatedAt(), s.getUpdatedAt()))
                .toList();
        return ResponseEntity.ok(summaries);
    }

    public record SagaSummary(UUID sagaId, String featureName, String status, String currentStage,
                               java.time.Instant createdAt, java.time.Instant updatedAt) {
    }

    private Object parseContextOrRaw(String context) {
        try {
            return new com.fasterxml.jackson.databind.ObjectMapper().readValue(context, Object.class);
        } catch (Exception e) {
            return context;
        }
    }
}
