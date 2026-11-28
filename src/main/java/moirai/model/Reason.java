package moirai.model;

public enum Reason {
    pendingTasks,
    backpressure,
    consumerLag,
    belowFairShare,
    idle,
    memoryPressure,
    atBound
}
