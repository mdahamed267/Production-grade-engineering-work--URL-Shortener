package com.mdahamed.saga.event;

/**
 * The full topic topology. This class IS the dependency graph: there is no
 * central orchestrator deciding "what runs next" - sequencing emerges
 * entirely from which topic each stage component consumes and which topic
 * it publishes to. See docs/architecture-overview.md for the diagram.
 *
 * Graph:
 *   SAGA_STARTED
 *     -> REQUIREMENTS_COMPLETED
 *       -> DESIGN_COMPLETED
 *         -> IMPLEMENTATION_COMPLETED   \
 *         -> TEST_GENERATION_COMPLETED  / (parallel fan-out from DESIGN_COMPLETED)
 *           -> INTEGRATION_READY (aggregator: waits for BOTH above)
 *             -> TESTING_COMPLETED
 *               -> DOCUMENTATION_COMPLETED
 *                 -> RELEASE_AWAITING_APPROVAL (human checkpoint, pauses)
 *                   -> RELEASE_APPROVED (published by the approval REST endpoint)
 *                     -> SAGA_COMPLETED
 *
 * Compensation (rollback) edges:
 *   IMPLEMENTATION_FAILED  -> DESIGN_ROLLBACK_REQUESTED (consumed by DesignStage)
 *   TESTING_FAILED         -> IMPLEMENTATION_ROLLBACK_REQUESTED (consumed by ImplementationStage)
 *
 * Re-planning edge:
 *   REQUIREMENTS_CHANGED -> REQUIREMENTS_COMPLETED (re-published with revision+1,
 *   re-triggers every downstream stage via the same normal edges above)
 */
public final class SagaTopics {

    private SagaTopics() {
    }

    public static final String SAGA_STARTED = "saga.started";
    public static final String REQUIREMENTS_CHANGED = "saga.requirements-changed";
    public static final String SAGA_COMPLETED = "saga.completed";

    public static final String REQUIREMENTS_COMPLETED = "stage.requirements-analysis.completed";

    public static final String DESIGN_COMPLETED = "stage.design.completed";
    public static final String DESIGN_ROLLBACK_REQUESTED = "stage.design.rollback-requested";

    public static final String IMPLEMENTATION_COMPLETED = "stage.implementation.completed";
    public static final String IMPLEMENTATION_FAILED = "stage.implementation.failed";
    public static final String IMPLEMENTATION_ROLLBACK_REQUESTED = "stage.implementation.rollback-requested";

    public static final String TEST_GENERATION_COMPLETED = "stage.test-generation.completed";

    public static final String INTEGRATION_READY = "stage.integration.ready";

    public static final String TESTING_COMPLETED = "stage.testing.completed";
    public static final String TESTING_FAILED = "stage.testing.failed";

    public static final String DOCUMENTATION_COMPLETED = "stage.documentation.completed";

    public static final String RELEASE_AWAITING_APPROVAL = "stage.release-readiness.awaiting-approval";
    public static final String RELEASE_APPROVED = "stage.release-readiness.approved";
    public static final String RELEASE_REJECTED = "stage.release-readiness.rejected";

    public static final String[] ALL = {
            SAGA_STARTED, REQUIREMENTS_CHANGED, SAGA_COMPLETED,
            REQUIREMENTS_COMPLETED,
            DESIGN_COMPLETED, DESIGN_ROLLBACK_REQUESTED,
            IMPLEMENTATION_COMPLETED, IMPLEMENTATION_FAILED, IMPLEMENTATION_ROLLBACK_REQUESTED,
            TEST_GENERATION_COMPLETED,
            INTEGRATION_READY,
            TESTING_COMPLETED, TESTING_FAILED,
            DOCUMENTATION_COMPLETED,
            RELEASE_AWAITING_APPROVAL, RELEASE_APPROVED, RELEASE_REJECTED
    };
}
