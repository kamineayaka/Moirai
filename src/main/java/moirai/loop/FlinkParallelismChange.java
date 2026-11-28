package moirai.loop;

/**
 * The only Flink mutation the control plane sends. It changes FlinkDeployment
 * parallelism and does not name or delete TaskManager pods.
 */
public record FlinkParallelismChange(String namespace, String jobId, int parallelism) {
}
