package moirai.loop;

import moirai.config.MoiraiProperties;
import moirai.model.Action;
import moirai.model.ApplyResult;
import moirai.model.Decision;
import moirai.model.FlinkObservation;
import moirai.model.Job;

public final class FlinkAdapter {
    private final FlinkDeploymentEditor editor;
    private final MoiraiProperties properties;

    public FlinkAdapter(FlinkDeploymentEditor editor, MoiraiProperties properties) {
        this.editor = editor;
        this.properties = properties;
    }

    public ApplyResult applyFlink(Job job, Decision decision, boolean checkpointSucceeded) {
        if (decision.targetReplicas() < 1) {
            return ApplyResult.failed(job.allocationReplicas(), "targetReplicas below 1");
        }
        if (decision.action() == Action.none) {
            return ApplyResult.skipped(job.allocationReplicas(), "action none");
        }
        if (!checkpointSucceeded) {
            return ApplyResult.skipped(job.allocationReplicas(), "checkpointSucceeded is false");
        }
        FlinkObservation flink = job.flink();
        if (flink == null || flink.runningTaskManagers() != job.allocationReplicas()) {
            return ApplyResult.skipped(
                    job.allocationReplicas(), "runningTaskManagers does not match parallelism");
        }
        if (decision.action() == Action.scaleDown && !lagBelowThreshold(flink)) {
            return ApplyResult.skipped(
                    job.allocationReplicas(), "consumerLag is not below the scale-down threshold");
        }
        try {
            editor.applyParallelism(new FlinkParallelismChange(
                    job.tenant(), job.id(), decision.targetReplicas()));
            return ApplyResult.applied(decision.targetReplicas(), "parallelism set");
        } catch (UnsupportedOperationException ex) {
            return ApplyResult.failed(job.allocationReplicas(), ex.getMessage());
        }
    }

    private boolean lagBelowThreshold(FlinkObservation flink) {
        Long threshold = properties.getFlinkScaleDownLagThreshold();
        return threshold != null && flink.consumerLag() < threshold;
    }
}
