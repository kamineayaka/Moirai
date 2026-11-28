package moirai.model;

public record ApplyResult(int appliedReplicas, ApplyStatus status, String detail) {

    public static ApplyResult applied(int replicas, String detail) {
        return new ApplyResult(replicas, ApplyStatus.applied, detail);
    }

    public static ApplyResult skipped(int currentReplicas, String detail) {
        return new ApplyResult(currentReplicas, ApplyStatus.skipped, detail);
    }

    public static ApplyResult failed(int currentReplicas, String detail) {
        return new ApplyResult(currentReplicas, ApplyStatus.failed, detail);
    }
}
