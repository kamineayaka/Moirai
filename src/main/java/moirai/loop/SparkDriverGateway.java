package moirai.loop;

import moirai.model.Job;

public interface SparkDriverGateway {
    boolean reachable(Job job);

    void requestTotalExecutors(Job job, int targetReplicas);

    void decommissionExcess(Job job, int targetReplicas);
}
