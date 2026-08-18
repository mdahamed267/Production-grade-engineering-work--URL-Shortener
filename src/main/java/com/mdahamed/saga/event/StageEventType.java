package com.mdahamed.saga.event;

/**
 * Outcome/kind of a choreography event. These values are what make the
 * dependency graph and gates auditable even though no central coordinator
 * exists: every consumer records one of these before/after acting, and the
 * sequence of (stage, type) rows in audit_log IS the execution history.
 */
public enum StageEventType {
    STARTED,
    GATE_PASSED,
    GATE_FAILED,
    COMPLETED,
    FAILED,
    RETRY,
    ROLLBACK_REQUESTED,
    ROLLED_BACK,
    GUARDRAIL_BLOCKED,
    SAFE_STOP_HALTED,
    AWAITING_APPROVAL,
    APPROVED,
    REJECTED,
    REPLAN_TRIGGERED
}
