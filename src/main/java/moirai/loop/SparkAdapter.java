package moirai.loop;

import moirai.config.MoiraiProperties;
import moirai.model.Action;
import moirai.model.ApplyResult;
import moirai.model.Decision;
import moirai.model.Job;

import java.time.Clock;
import java.time.Duration;

public final class SparkAdapter {
    private final SparkDriverGateway drivers;
    private final MoiraiProperties properties;
    private final Clock clock;

    public SparkAdapter(SparkDriverGateway drivers, MoiraiProperties properties, Clock clock) {
        this.drivers = drivers;
        this.properties = properties;
        this.clock = clock;
    }

    public ApplyResult applySpark(Job job, Decision decision) {
        if (decision.targetReplicas() < 1) {
            return ApplyResult.failed(job.allocationReplicas(), "targetReplicas below 1");
        }
        if (decision.action() == Action.none) {
            return ApplyResult.skipped(job.allocationReplicas(), "action none");
        }
        if (inCooldown(job)) {
            return ApplyResult.skipped(job.allocationReplicas(), "cooldown");
        }
        try {
            if (!drivers.reachable(job)) {
                return ApplyResult.skipped(job.allocationReplicas(), "driver unreachable");
            }
            if (decision.action() == Action.scaleUp) {
                drivers.requestTotalExecutors(job, decision.targetReplicas());
            } else {
                drivers.decommissionExcess(job, decision.targetReplicas());
            }
            return ApplyResult.applied(decision.targetReplicas(), "requested");
        } catch (UnsupportedOperationException ex) {
            return ApplyResult.failed(job.allocationReplicas(), ex.getMessage());
        }
    }

    private boolean inCooldown(Job job) {
        if (job.lastAllocationChangeAt() == null) {
            return false;
        }
        Duration elapsed = Duration.between(job.lastAllocationChangeAt(), clock.instant());
        return elapsed.compareTo(properties.getSparkCooldown()) < 0;
    }
}
