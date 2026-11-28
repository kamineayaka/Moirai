package moirai.spark;

import java.util.List;

public final class UnboundSparkExecutorAllocation implements ExecutorAllocation {
    public static final String MESSAGE =
            "Binding requestTotalExecutors and decommission to a live Spark driver is blocked on cluster integration";

    @Override
    public boolean requestTotalExecutors(int targetExecutors) {
        throw new UnsupportedOperationException(MESSAGE);
    }

    @Override
    public List<String> executorIds() {
        throw new UnsupportedOperationException(MESSAGE);
    }

    @Override
    public List<String> decommission(List<String> executorIds) {
        throw new UnsupportedOperationException(MESSAGE);
    }
}
