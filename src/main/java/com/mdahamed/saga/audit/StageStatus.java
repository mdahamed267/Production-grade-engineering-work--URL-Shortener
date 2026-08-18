package com.mdahamed.saga.audit;

public final class StageStatus {
    private StageStatus() {
    }

    public static final String PENDING = "PENDING";
    public static final String RUNNING = "RUNNING";
    public static final String AWAITING_APPROVAL = "AWAITING_APPROVAL";
    public static final String COMPLETED = "COMPLETED";
    public static final String FAILED = "FAILED";
    public static final String ROLLED_BACK = "ROLLED_BACK";
}
