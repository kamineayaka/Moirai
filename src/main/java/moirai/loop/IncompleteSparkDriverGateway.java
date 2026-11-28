package moirai.loop;

import moirai.model.Job;

public final class IncompleteSparkDriverGateway implements SparkDriverGateway {
    public static final String MESSAGE =
            "Delivering the target executor count to the driver pod is blocked on cluster integration";

    @Override
    public boolean reachable(Job job) {
        throw new UnsupportedOperationException(MESSAGE);
    }

    @Override
    public void requestTotalExecutors(Job job, int targetReplicas) {
        throw new UnsupportedOperationException(MESSAGE);
    }

    @Override
    public void decommissionExcess(Job job, int targetReplicas) {
        throw new UnsupportedOperationException(MESSAGE);
    }
}
