package moirai.loop;

import moirai.config.MoiraiProperties;
import moirai.model.Action;
import moirai.model.ApplyResult;
import moirai.model.Decision;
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
        if (decision.action() == Action.scaleDown && !lagBelowThreshold(job)) {
            return ApplyResult.skipped(job.allocationReplicas(), "consumerLag is not below the scale-down threshold");
        }
        try {
            editor.setParallelism(job, decision.targetReplicas());
            return ApplyResult.applied(decision.targetReplicas(), "parallelism set");
        } catch (UnsupportedOperationException ex) {
            return ApplyResult.failed(job.allocationReplicas(), ex.getMessage());
        }
    }

    private boolean lagBelowThreshold(Job job) {
        Long threshold = properties.getFlinkScaleDownLagThreshold();
        Long lag = job.consumerLag();
        return threshold != null && lag != null && lag < threshold;
    }
}
