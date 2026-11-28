package moirai.model;

public record AdmitResult(boolean accepted, Integer initialReplicas, Integer queuePosition, int limitReplicas) {

    public static AdmitResult accepted(int initialReplicas, int limitReplicas) {
        return new AdmitResult(true, initialReplicas, null, limitReplicas);
    }

    public static AdmitResult queued(int queuePosition, int limitReplicas) {
        return new AdmitResult(false, null, queuePosition, limitReplicas);
    }
}
