package moirai.spark;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

public final class DriverAllocation {
    private final ExecutorAllocation executors;
    private final SparkConfView conf;

    public DriverAllocation(ExecutorAllocation executors, SparkConfView conf) {
        this.executors = executors;
        this.conf = conf;
    }

    public PluginAcceptance receive(int targetExecutors) {
        if (targetExecutors < 1) {
            return PluginAcceptance.rejected(targetExecutors, "target executors below 1");
        }
        String violation = SparkDriverSettings.violation(conf);
        if (violation != null) {
            return PluginAcceptance.rejected(targetExecutors, violation);
        }
        List<String> reported = executors.executorIds();
        if (reported == null) {
            return PluginAcceptance.rejected(targetExecutors, "executor ids unavailable");
        }
        List<String> running = new ArrayList<>(reported);
        running.sort(Comparator.naturalOrder());
        if (targetExecutors > running.size()) {
            if (!executors.requestTotalExecutors(targetExecutors)) {
                return PluginAcceptance.rejected(targetExecutors, "requestTotalExecutors declined");
            }
            return PluginAcceptance.accepted(targetExecutors, "requestTotalExecutors");
        }
        if (targetExecutors < running.size()) {
            List<String> excess = List.copyOf(running.subList(targetExecutors, running.size()));
            List<String> decommissioned = executors.decommission(excess);
            if (decommissioned == null || !sameIds(decommissioned, excess)) {
                return PluginAcceptance.rejected(targetExecutors, "decommission declined");
            }
            return PluginAcceptance.accepted(targetExecutors, "decommission");
        }
        return PluginAcceptance.accepted(targetExecutors, "already at target");
    }

    private static boolean sameIds(List<String> decommissioned, List<String> excess) {
        return decommissioned.size() == excess.size() && decommissioned.containsAll(excess);
    }
}
