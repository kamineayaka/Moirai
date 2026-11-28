package moirai.loop;

import moirai.model.Job;
import moirai.spark.ExecutorAllocation;
import moirai.spark.MoiraiDriverPlugin;
import moirai.spark.PluginAcceptance;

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

final class RecordingAllocation implements ExecutorAllocation {
    List<String> ids = List.of();
    boolean declineRequest;
    final List<String> calls = new ArrayList<>();

    @Override
    public boolean requestTotalExecutors(int targetExecutors) {
        calls.add("requestTotalExecutors:" + targetExecutors);
        return !declineRequest;
    }

    @Override
    public List<String> executorIds() {
        return ids;
    }

    @Override
    public List<String> decommission(List<String> executorIds) {
        calls.add("decommission:" + String.join(",", executorIds));
        return List.copyOf(executorIds);
    }
}

final class PluginBackedDriver implements SparkDriverGateway {
    private final MoiraiDriverPlugin plugin;
    boolean reachable = true;

    PluginBackedDriver(MoiraiDriverPlugin plugin) {
        this.plugin = plugin;
    }

    @Override
    public boolean reachable(Job job) {
        return reachable;
    }

    @Override
    public void requestTotalExecutors(Job job, int targetReplicas) {
        accept(targetReplicas);
    }

    @Override
    public void decommissionExcess(Job job, int targetReplicas) {
        accept(targetReplicas);
    }

    private void accept(int targetReplicas) {
        PluginAcceptance acceptance = plugin.receive(targetReplicas);
        if (!acceptance.applied()) {
            throw new UnsupportedOperationException(acceptance.detail());
        }
    }
}

final class FakeEditor implements FlinkDeploymentEditor {
    boolean fail;
    final List<FlinkParallelismChange> changes = new ArrayList<>();

    @Override
    public void applyParallelism(FlinkParallelismChange change) {
        if (fail) {
            throw new UnsupportedOperationException(IncompleteFlinkDeploymentEditor.MESSAGE);
        }
        changes.add(change);
    }
}
