package moirai.loop;

import moirai.model.Job;

public final class IncompleteFlinkDeploymentEditor implements FlinkDeploymentEditor {
    public static final String MESSAGE = "Flink Kubernetes Operator apply is not implemented in this slice";

    @Override
    public void setParallelism(Job job, int targetReplicas) {
        throw new UnsupportedOperationException(MESSAGE);
    }
}
