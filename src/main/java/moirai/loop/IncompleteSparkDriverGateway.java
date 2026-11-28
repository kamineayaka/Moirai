package moirai.loop;

import moirai.model.Job;

public final class IncompleteSparkDriverGateway implements SparkDriverGateway {
    public static final String MESSAGE = "Spark driver plugin is not implemented in this slice";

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
