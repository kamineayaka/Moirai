package moirai.model;

public record Decision(String jobId, int targetReplicas, Action action, Reason reason) {

    public static Decision none(String jobId, int allocationReplicas) {
        return new Decision(jobId, allocationReplicas, Action.none, null);
    }

    public static Decision none(String jobId, int allocationReplicas, Reason reason) {
        return new Decision(jobId, allocationReplicas, Action.none, reason);
    }
}
