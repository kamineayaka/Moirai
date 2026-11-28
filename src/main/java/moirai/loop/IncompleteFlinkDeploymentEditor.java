package moirai.loop;

public final class IncompleteFlinkDeploymentEditor implements FlinkDeploymentEditor {
    public static final String MESSAGE =
            "Patching FlinkDeployment parallelism is blocked on cluster integration. "
                    + "The control plane does not delete TaskManager pods. "
                    + "The operator rescales after the successful checkpoint.";

    @Override
    public void applyParallelism(FlinkParallelismChange change) {
        throw new UnsupportedOperationException(MESSAGE);
    }
}
