package com.mdahamed.saga.controller;

import com.mdahamed.saga.approval.ApprovalCheckpoint;
import com.mdahamed.saga.approval.ApprovalService;
import com.mdahamed.saga.dto.ApprovalDecisionRequest;
import com.mdahamed.saga.event.StageNames;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

/**
 * The only human-in-the-loop write path in the system. Approving/rejecting
 * here publishes stage.release-readiness.approved/rejected, which is
 * consumed by ReleaseReadinessStage exactly like any other choreography
 * event - the controller does not reach into the pipeline directly.
 */
@RestController
@RequestMapping("/api/v1/saga")
@RequiredArgsConstructor
public class ApprovalController {

    private final ApprovalService approvalService;

    @PostMapping("/{sagaId}/approve")
    public ResponseEntity<ApprovalCheckpoint> approve(
            @PathVariable UUID sagaId, @Valid @RequestBody ApprovalDecisionRequest request) {
        ApprovalCheckpoint checkpoint = approvalService.decide(
                sagaId, StageNames.RELEASE_READINESS, request.approved(), request.decidedBy(), request.notes());
        return ResponseEntity.ok(checkpoint);
    }
}
