package moirai.loop;

import moirai.model.Job;

import java.util.ArrayList;
import java.util.List;

final class FakeDriver implements SparkDriverGateway {
    boolean reachable = true;
    boolean throwOnReachable;
    boolean throwOnDecommission;
    final List<String> calls = new ArrayList<>();

    @Override
    public boolean reachable(Job job) {
        if (throwOnReachable) {
            throw new UnsupportedOperationException(IncompleteSparkDriverGateway.MESSAGE);
        }
        return reachable;
    }

    @Override
    public void requestTotalExecutors(Job job, int targetReplicas) {
        calls.add("up:" + targetReplicas);
    }

    @Override
    public void decommissionExcess(Job job, int targetReplicas) {
        if (throwOnDecommission) {
            throw new UnsupportedOperationException("decommission failed");
        }
        calls.add("down:" + targetReplicas);
    }
}

final class FakeEditor implements FlinkDeploymentEditor {
    boolean fail;
    final List<Integer> parallelisms = new ArrayList<>();

    @Override
    public void setParallelism(Job job, int targetReplicas) {
        if (fail) {
            throw new UnsupportedOperationException(IncompleteFlinkDeploymentEditor.MESSAGE);
        }
        parallelisms.add(targetReplicas);
    }
}
