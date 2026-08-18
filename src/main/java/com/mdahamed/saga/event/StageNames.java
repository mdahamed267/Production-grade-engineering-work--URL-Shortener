package com.mdahamed.saga.event;

public final class StageNames {
    private StageNames() {
    }

    public static final String REQUIREMENTS_ANALYSIS = "requirements-analysis";
    public static final String DESIGN = "design";
    public static final String IMPLEMENTATION = "implementation";
    public static final String TEST_GENERATION = "test-generation";
    public static final String INTEGRATION_AGGREGATOR = "integration-aggregator";
    public static final String TESTING = "testing";
    public static final String DOCUMENTATION = "documentation";
    public static final String RELEASE_READINESS = "release-readiness";
}
