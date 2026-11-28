package moirai.model;

public record FlinkObservation(
        boolean backpressure,
        long consumerLag,
        int runningTaskManagers,
        boolean checkpointSucceeded) {
}
