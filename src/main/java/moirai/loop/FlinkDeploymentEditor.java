package moirai.loop;

/**
 * Writes a new parallelism onto a FlinkDeployment. The Flink Kubernetes Operator
 * rescales after the checkpoint that already succeeded. This editor does not
 * delete TaskManager pods, including pods that still hold unmigrated state.
 */
public interface FlinkDeploymentEditor {
    void applyParallelism(FlinkParallelismChange change);
}
