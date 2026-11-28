package moirai.loop;

import moirai.model.Job;

public interface FlinkDeploymentEditor {
    void setParallelism(Job job, int targetReplicas);
}
