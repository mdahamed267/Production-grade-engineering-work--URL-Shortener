package com.mdahamed.saga.audit;

public final class SagaStatus {
    private SagaStatus() {
    }

    public static final String STARTED = "STARTED";
    public static final String IN_PROGRESS = "IN_PROGRESS";
    public static final String AWAITING_APPROVAL = "AWAITING_APPROVAL";
    public static final String COMPLETED = "COMPLETED";
    public static final String FAILED = "FAILED";
    public static final String SAFE_STOPPED = "SAFE_STOPPED";
}
