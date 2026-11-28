package moirai.loop;

import moirai.PolicyLab;
import moirai.model.Action;
import moirai.model.Decision;
import moirai.model.Reason;
import moirai.model.Sample;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class AllocationPolicyTest {

    @Test
    void sparkScalesUpWhenPendingTasksAndBelowFairShare() {
        PolicyLab lab = new PolicyLab();
        lab.spark("s", 1, 1, 4);
        Decision decision = lab.decide().get("s");
        assertThat(decision.action()).isEqualTo(Action.scaleUp);
        assertThat(decision.targetReplicas()).isEqualTo(10);
        assertThat(decision.reason()).isEqualTo(Reason.pendingTasks);
    }

    @Test
    void sparkScalesDownToRequestWhenPendingClearsAndUsageDrops() {
        PolicyLab lab = new PolicyLab();
        lab.spark("s", 4, 1, 0);
        Decision decision = lab.decide().get("s");
        assertThat(decision.action()).isEqualTo(Action.scaleDown);
        assertThat(decision.targetReplicas()).isEqualTo(1);
    }

    @Test
    void sparkDoesNotScaleUpWithoutPendingTasks() {
        PolicyLab lab = new PolicyLab();
        lab.spark("s", 1, 1, 0);
        Decision decision = lab.decide().get("s");
        assertThat(decision.action()).isEqualTo(Action.none);
        assertThat(decision.targetReplicas()).isEqualTo(1);
    }

    @Test
    void sparkExecutorCountMismatchDoesNotBlockScale() {
        PolicyLab lab = new PolicyLab();
        lab.spark("s", 4, 1, 3);
        assertThat(lab.decide().get("s").action()).isEqualTo(Action.scaleUp);
    }

    @Test
    void flinkScalesUpOnBackpressure() {
        PolicyLab lab = new PolicyLab();
        lab.flink("f", 1, 1, true, 0, 1, false);
        Decision decision = lab.decide().get("f");
        assertThat(decision.action()).isEqualTo(Action.scaleUp);
        assertThat(decision.reason()).isEqualTo(Reason.backpressure);
    }

    @Test
    void flinkScalesUpWhenConsumerLagAboveThreshold() {
        PolicyLab lab = new PolicyLab();
        lab.flink("f", 1, 1, false, 101, 1, true);
        Decision decision = lab.decide().get("f");
        assertThat(decision.action()).isEqualTo(Action.scaleUp);
        assertThat(decision.reason()).isEqualTo(Reason.consumerLag);
    }

    @Test
    void lagIsNotDemandWhenThresholdUnset() {
        PolicyLab lab = new PolicyLab();
        lab.settings = lab.settings.withThresholds(null, 10L);
        lab.flink("f", 1, 1, false, 1_000, 1, true);
        assertThat(lab.decide().get("f").action()).isNotEqualTo(Action.scaleUp);
    }

    @Test
    void backpressureIsDemandWhenLagThresholdUnset() {
        PolicyLab lab = new PolicyLab();
        lab.settings = lab.settings.withThresholds(null, 10L);
        lab.flink("f", 1, 1, true, 1_000, 1, true);
        Decision decision = lab.decide().get("f");
        assertThat(decision.action()).isEqualTo(Action.scaleUp);
        assertThat(decision.reason()).isEqualTo(Reason.backpressure);
    }

    @Test
    void lagEqualToDemandThresholdIsNotDemand() {
        PolicyLab lab = new PolicyLab();
        lab.flink("f", 1, 1, false, 100, 1, true);
        assertThat(lab.decide().get("f").action()).isNotEqualTo(Action.scaleUp);
    }

    @Test
    void lagEqualToScaleDownThresholdDoesNotScaleDown() {
        PolicyLab lab = new PolicyLab();
        lab.flink("f", 4, 1, false, 10, 4, true);
        assertThat(lab.decide().get("f").action()).isNotEqualTo(Action.scaleDown);
        assertThat(lab.decide().get("f").targetReplicas()).isEqualTo(4);
    }

    @Test
    void flinkScalesDownWhenLagBelowThresholdAndUsageDrops() {
        PolicyLab lab = new PolicyLab();
        lab.flink("f", 4, 1, false, 9, 4, true);
        Decision decision = lab.decide().get("f");
        assertThat(decision.action()).isEqualTo(Action.scaleDown);
        assertThat(decision.targetReplicas()).isEqualTo(1);
    }

    @Test
    void flinkDoesNotScaleDownWhenLagStaysHigh() {
        PolicyLab lab = new PolicyLab();
        lab.flink("f", 4, 1, false, 50, 4, true);
        Decision decision = lab.decide().get("f");
        assertThat(decision.action()).isEqualTo(Action.none);
        assertThat(decision.targetReplicas()).isEqualTo(4);
    }

    @Test
    void flinkInLagDeadZoneDoesNotScale() {
        PolicyLab lab = new PolicyLab();
        lab.flink("f", 4, 1, false, 50, 4, true);
        Decision decision = lab.decide().get("f");
        assertThat(decision.action()).isNotEqualTo(Action.scaleUp);
        assertThat(decision.action()).isNotEqualTo(Action.scaleDown);
    }

    @Test
    void lowCpuAloneDoesNotScaleDownFlink() {
        PolicyLab lab = new PolicyLab();
        lab.flink("f", 4, 1, false, 0, 4, true, lab.quietSamples(), null, 0.1, 3_500);
        assertThat(lab.decide().get("f").action()).isNotEqualTo(Action.scaleDown);
        assertThat(lab.decide().get("f").targetReplicas()).isEqualTo(4);
    }

    @Test
    void flinkScalesDownTowardFairShareDespiteLowCpu() {
        PolicyLab lab = new PolicyLab();
        List<Sample> busy = List.of(
                new Sample(lab.now.minus(Duration.ofMinutes(3)), 1_500, 1.5),
                new Sample(lab.now.minus(Duration.ofMinutes(2)), 1_500, 1.5),
                new Sample(lab.now.minus(Duration.ofMinutes(1)), 1_500, 1.5));
        lab.flink("wide", 6, 1, true, 0, 6, true, lab.quietSamples(), null, 0.1, 3_500);
        lab.flink("narrow", 2, 3, true, 0, 2, true, busy, null, 1.5, 1_500);
        Decision wide = lab.decide().get("wide");
        assertThat(wide.action()).isEqualTo(Action.scaleDown);
        assertThat(wide.targetReplicas()).isEqualTo(3);
        assertThat(wide.reason()).isEqualTo(Reason.belowFairShare);
    }

    @Test
    void flinkAboveFairShareDoesNotScaleDownWhenLagStaysHigh() {
        PolicyLab lab = new PolicyLab();
        List<Sample> busy = List.of(
                new Sample(lab.now.minus(Duration.ofMinutes(3)), 1_500, 1.5),
                new Sample(lab.now.minus(Duration.ofMinutes(2)), 1_500, 1.5),
                new Sample(lab.now.minus(Duration.ofMinutes(1)), 1_500, 1.5));
        lab.flink("wide", 6, 1, true, 50, 6, true, lab.quietSamples(), null, 0.1, 3_500);
        lab.flink("narrow", 2, 3, true, 0, 2, true, busy, null, 1.5, 1_500);
        Decision wide = lab.decide().get("wide");
        assertThat(wide.action()).isNotEqualTo(Action.scaleDown);
        assertThat(wide.targetReplicas()).isEqualTo(6);
    }

    @Test
    void flinkScalesDownWhenIdleAndLagBelowThreshold() {
        PolicyLab lab = new PolicyLab();
        lab.schedulable = 0;
        lab.flink("f", 4, 1, true, 0, 4, true, idleSamples(lab, Duration.ofSeconds(70)), null, 0.1, 100);
        Decision decision = lab.decide().get("f");
        assertThat(decision.action()).isEqualTo(Action.scaleDown);
        assertThat(decision.reason()).isEqualTo(Reason.idle);
        assertThat(decision.targetReplicas()).isEqualTo(1);
    }

    @Test
    void flinkIdleDoesNotScaleDownWhenLagStaysHigh() {
        PolicyLab lab = new PolicyLab();
        lab.schedulable = 0;
        lab.flink("f", 4, 1, true, 50, 4, true, idleSamples(lab, Duration.ofSeconds(70)), null, 0.1, 100);
        Decision decision = lab.decide().get("f");
        assertThat(decision.action()).isNotEqualTo(Action.scaleDown);
        assertThat(decision.targetReplicas()).isEqualTo(4);
    }

    @Test
    void unsetScaleDownThresholdDoesNotScaleDownFlink() {
        PolicyLab lab = new PolicyLab();
        lab.settings = lab.settings.withThresholds(100L, null);
        lab.flink("f", 4, 1, false, 0, 4, true);
        Decision decision = lab.decide().get("f");
        assertThat(decision.action()).isNotEqualTo(Action.scaleDown);
        assertThat(decision.targetReplicas()).isEqualTo(4);
    }

    @Test
    void weightsShareAllocatableFairly() {
        PolicyLab lab = new PolicyLab();
        lab.spark("light", 1, 1, 2);
        lab.spark("heavy", 1, 3, 2);
        var decisions = lab.decide();
        assertThat(decisions.get("light").targetReplicas()).isEqualTo(3);
        assertThat(decisions.get("heavy").targetReplicas()).isEqualTo(7);
        assertThat(decisions.get("light").targetReplicas()).isLessThanOrEqualTo(10);
        assertThat(decisions.get("heavy").targetReplicas()).isLessThanOrEqualTo(10);
    }

    @Test
    void fairShareDoesNotExceedLimitReplicas() {
        PolicyLab lab = new PolicyLab();
        lab.quota(1_000, 4_000);
        lab.spark("s", 1, 1, 2);
        Decision decision = lab.decide().get("s");
        assertThat(decision.targetReplicas()).isEqualTo(4);
        assertThat(decision.action()).isEqualTo(Action.scaleUp);
    }

    @Test
    void steadyStateHoldsFairShare() {
        PolicyLab lab = new PolicyLab();
        lab.sparkUsage("light", 3, 1, 2, 2.0, 2_000);
        lab.sparkUsage("heavy", 7, 3, 2, 5.0, 5_000);
        var decisions = lab.decide();
        assertThat(decisions.get("light").action()).isEqualTo(Action.none);
        assertThat(decisions.get("heavy").action()).isEqualTo(Action.none);
        assertThat(decisions.get("light").targetReplicas()).isEqualTo(3);
        assertThat(decisions.get("heavy").targetReplicas()).isEqualTo(7);
    }

    @Test
    void scalesDownTowardFairShareWhenShareShrinks() {
        PolicyLab lab = new PolicyLab();
        lab.spark("high", 8, 1, 2);
        lab.sparkUsage("low", 2, 1, 2, 1.5, 1_500);
        var decisions = lab.decide();
        assertThat(decisions.get("high").action()).isEqualTo(Action.scaleDown);
        assertThat(decisions.get("high").targetReplicas()).isEqualTo(5);
        assertThat(decisions.get("high").reason()).isEqualTo(Reason.belowFairShare);
        assertThat(decisions.get("low").action()).isEqualTo(Action.none);
        assertThat(decisions.get("low").targetReplicas()).isEqualTo(2);
    }

    @Test
    void fewerThanThreeSamplesDoesNotScaleUp() {
        PolicyLab lab = new PolicyLab();
        lab.spark("s", 1, 1, 5, twoSamples(lab), null);
        Decision decision = lab.decide().get("s");
        assertThat(decision.action()).isEqualTo(Action.none);
        assertThat(decision.targetReplicas()).isEqualTo(1);
    }

    @Test
    void fewerThanThreeSamplesMayScaleDown() {
        PolicyLab lab = new PolicyLab();
        lab.spark("s", 4, 1, 0, twoSamples(lab), null);
        Decision decision = lab.decide().get("s");
        assertThat(decision.action()).isEqualTo(Action.scaleDown);
        assertThat(decision.targetReplicas()).isEqualTo(1);
    }

    @Test
    void predictedSumAboveCapacityBlocksScaleUp() {
        PolicyLab lab = busyMemory(new PolicyLab());
        lab.capacityMemory = predictedPair(lab) - 1;
        var decisions = lab.decide();
        assertThat(decisions.get("a").action()).isEqualTo(Action.none);
        assertThat(decisions.get("b").action()).isEqualTo(Action.none);
        assertThat(decisions.get("a").targetReplicas()).isEqualTo(1);
    }

    @Test
    void predictedSumEqualToCapacityAllowsScaleUp() {
        PolicyLab lab = busyMemory(new PolicyLab());
        lab.capacityMemory = predictedPair(lab);
        assertThat(lab.decide().get("a").action()).isEqualTo(Action.scaleUp);
        assertThat(lab.decide().get("b").action()).isEqualTo(Action.scaleUp);
    }

    @Test
    void missingPredictionBlocksEveryScaleUp() {
        PolicyLab lab = new PolicyLab();
        lab.sparkWithoutMetrics("a", 1);
        lab.spark("b", 1, 1, 5);
        var decisions = lab.decide();
        assertThat(decisions.get("a").action()).isEqualTo(Action.none);
        assertThat(decisions.get("b").action()).isEqualTo(Action.none);
        assertThat(decisions.get("b").targetReplicas()).isEqualTo(1);
    }

    @Test
    void memoryPressureBlocksScaleUpButNotScaleDown() {
        PolicyLab lab = new PolicyLab();
        lab.pressure = true;
        lab.spark("up", 1, 1, 5);
        lab.sparkIn("team-b", "down", 4, 1, 0);
        var decisions = lab.decide();
        assertThat(decisions.get("up").action()).isEqualTo(Action.none);
        assertThat(decisions.get("up").reason()).isEqualTo(Reason.memoryPressure);
        assertThat(decisions.get("down").action()).isEqualTo(Action.scaleDown);
    }

    @Test
    void scaleUpCappedBySchedulableReplicas() {
        PolicyLab lab = new PolicyLab();
        lab.schedulable = 2;
        lab.spark("s", 1, 1, 4);
        Decision decision = lab.decide().get("s");
        assertThat(decision.action()).isEqualTo(Action.scaleUp);
        assertThat(decision.targetReplicas()).isEqualTo(3);
    }

    @Test
    void unknownSchedulableReplicasBlocksScaleUp() {
        PolicyLab lab = new PolicyLab();
        lab.schedulable = null;
        lab.spark("s", 1, 1, 4);
        Decision decision = lab.decide().get("s");
        assertThat(decision.action()).isEqualTo(Action.none);
        assertThat(decision.targetReplicas()).isEqualTo(1);
    }

    @Test
    void sparkCooldownBlocksUntilSixtySeconds() {
        PolicyLab blocked = new PolicyLab();
        blocked.spark("s", 1, 1, 4, blocked.quietSamples(), blocked.now.minus(Duration.ofSeconds(59)));
        assertThat(blocked.decide().get("s").action()).isEqualTo(Action.none);

        PolicyLab open = new PolicyLab();
        open.spark("s", 1, 1, 4, open.quietSamples(), open.now.minus(Duration.ofSeconds(60)));
        assertThat(open.decide().get("s").action()).isEqualTo(Action.scaleUp);
    }

    @Test
    void flinkCooldownBlocksUntilOneHundredEightySeconds() {
        PolicyLab blocked = new PolicyLab();
        blocked.flink("f", 1, 1, true, 0, 1, true, blocked.quietSamples(), blocked.now.minus(Duration.ofSeconds(179)), 0.1, 100);
        assertThat(blocked.decide().get("f").action()).isEqualTo(Action.none);

        PolicyLab open = new PolicyLab();
        open.flink("f", 1, 1, true, 0, 1, true, open.quietSamples(), open.now.minus(Duration.ofSeconds(180)), 0.1, 100);
        assertThat(open.decide().get("f").action()).isEqualTo(Action.scaleUp);
    }

    @Test
    void firstScaleIsNotCooling() {
        PolicyLab lab = new PolicyLab();
        lab.spark("s", 1, 1, 4, lab.quietSamples(), null);
        assertThat(lab.decide().get("s").action()).isEqualTo(Action.scaleUp);
    }

    @Test
    void quotaShrinkWaitsForCooldownThenScalesDown() {
        PolicyLab cooling = new PolicyLab();
        cooling.quota(2, 1_000_000);
        cooling.spark("s", 5, 1, 0, cooling.quietSamples(), cooling.now.minus(Duration.ofSeconds(10)));
        Decision held = cooling.decide().get("s");
        assertThat(held.action()).isEqualTo(Action.none);
        assertThat(held.targetReplicas()).isEqualTo(5);

        PolicyLab ready = new PolicyLab();
        ready.quota(2, 1_000_000);
        ready.spark("s", 5, 1, 0, ready.quietSamples(), ready.now.minus(Duration.ofSeconds(60)));
        Decision decision = ready.decide().get("s");
        assertThat(decision.action()).isEqualTo(Action.scaleDown);
        assertThat(decision.targetReplicas()).isEqualTo(2);
        assertThat(decision.reason()).isEqualTo(Reason.atBound);
    }

    @Test
    void limitShrinkDoesNotNeedMetrics() {
        PolicyLab lab = new PolicyLab();
        lab.quota(2, 1_000_000);
        lab.sparkWithoutMetrics("s", 5);
        Decision decision = lab.decide().get("s");
        assertThat(decision.action()).isEqualTo(Action.scaleDown);
        assertThat(decision.targetReplicas()).isEqualTo(2);
    }

    @Test
    void limitBelowRequestDoesNotGoBelowOne() {
        PolicyLab lab = new PolicyLab();
        lab.quota(0.5, 1_000_000);
        lab.sparkWithoutMetrics("s", 4);
        Decision decision = lab.decide().get("s");
        assertThat(decision.action()).isEqualTo(Action.scaleDown);
        assertThat(decision.targetReplicas()).isEqualTo(1);
    }

    @Test
    void flinkTaskManagerMismatchIsActionNone() {
        PolicyLab lab = new PolicyLab();
        lab.flink("f", 4, 1, true, 0, 2, true);
        Decision decision = lab.decide().get("f");
        assertThat(decision.action()).isEqualTo(Action.none);
        assertThat(decision.targetReplicas()).isEqualTo(4);
    }

    @Test
    void flinkTaskManagerMismatchBlocksLimitShrink() {
        PolicyLab lab = new PolicyLab();
        lab.quota(2, 1_000_000);
        lab.flink("f", 5, 1, false, 0, 2, true);
        Decision decision = lab.decide().get("f");
        assertThat(decision.action()).isEqualTo(Action.none);
        assertThat(decision.targetReplicas()).isEqualTo(5);
    }

    @Test
    void flinkLimitShrinkWaitsUntilLagIsBelowThreshold() {
        PolicyLab held = new PolicyLab();
        held.quota(2, 1_000_000);
        held.flink("f", 5, 1, false, 50, 5, true);
        Decision waiting = held.decide().get("f");
        assertThat(waiting.action()).isEqualTo(Action.none);
        assertThat(waiting.targetReplicas()).isEqualTo(5);

        PolicyLab ready = new PolicyLab();
        ready.quota(2, 1_000_000);
        ready.flink("f", 5, 1, false, 9, 5, false);
        Decision decision = ready.decide().get("f");
        assertThat(decision.action()).isEqualTo(Action.scaleDown);
        assertThat(decision.targetReplicas()).isEqualTo(2);
        assertThat(decision.reason()).isEqualTo(Reason.atBound);
    }

    @Test
    void unsetScaleDownThresholdBlocksFlinkLimitShrink() {
        PolicyLab lab = new PolicyLab();
        lab.settings = lab.settings.withThresholds(100L, null);
        lab.quota(2, 1_000_000);
        lab.flink("f", 5, 1, false, 0, 5, true);
        Decision decision = lab.decide().get("f");
        assertThat(decision.action()).isEqualTo(Action.none);
        assertThat(decision.targetReplicas()).isEqualTo(5);
    }

    @Test
    void flinkLimitShrinkWithoutObservationIsActionNone() {
        PolicyLab lab = new PolicyLab();
        lab.quota(2, 1_000_000);
        lab.flinkWithoutMetrics("f", 5);
        Decision decision = lab.decide().get("f");
        assertThat(decision.action()).isEqualTo(Action.none);
        assertThat(decision.targetReplicas()).isEqualTo(5);
    }

    @Test
    void flinkLimitShrinkWaitsForCooldown() {
        PolicyLab lab = new PolicyLab();
        lab.quota(2, 1_000_000);
        lab.flink("f", 5, 1, false, 0, 5, true, lab.quietSamples(), lab.now.minus(Duration.ofSeconds(10)), 0.1, 100);
        Decision decision = lab.decide().get("f");
        assertThat(decision.action()).isEqualTo(Action.none);
        assertThat(decision.targetReplicas()).isEqualTo(5);
    }

    @Test
    void checkpointSuccessDoesNotDecideTheScale() {
        PolicyLab lab = new PolicyLab();
        lab.flink("f", 1, 1, true, 0, 1, false);
        assertThat(lab.decide().get("f").action()).isEqualTo(Action.scaleUp);
    }

    @Test
    void idleScalesDownWhenFairShareIsNotLower() {
        PolicyLab lab = new PolicyLab();
        lab.schedulable = 0;
        lab.spark("s", 4, 1, 8, idleSamples(lab, Duration.ofSeconds(70)), null);
        Decision decision = lab.decide().get("s");
        assertThat(decision.action()).isEqualTo(Action.scaleDown);
        assertThat(decision.targetReplicas()).isEqualTo(1);
        assertThat(decision.reason()).isEqualTo(Reason.idle);
    }

    @Test
    void idleDoesNotFireAtExactlySixtySeconds() {
        PolicyLab lab = new PolicyLab();
        lab.schedulable = 0;
        lab.spark("s", 4, 1, 8, idleSamples(lab, Duration.ofSeconds(60)), null);
        Decision decision = lab.decide().get("s");
        assertThat(decision.action()).isEqualTo(Action.none);
        assertThat(decision.targetReplicas()).isEqualTo(4);
    }

    @Test
    void sampleOlderThanFiveMinutesIsExcluded() {
        PolicyLab lab = new PolicyLab();
        lab.capacityMemory = 1_000_000;
        List<Sample> samples = List.of(
                new Sample(lab.now.minus(Duration.ofMinutes(6)), 10_000_000, 0.1),
                new Sample(lab.now.minus(Duration.ofMinutes(5)), 100, 0.1),
                new Sample(lab.now.minus(Duration.ofMinutes(3)), 100, 0.1),
                new Sample(lab.now.minus(Duration.ofMinutes(1)), 100, 0.1));
        lab.spark("s", 1, 1, 4, samples, null);
        assertThat(lab.decide().get("s").action()).isEqualTo(Action.scaleUp);
    }

    @Test
    void actionNoneKeepsTargetAtAllocation() {
        PolicyLab lab = new PolicyLab();
        lab.sparkWithoutMetrics("s", 2);
        Decision decision = lab.decide().get("s");
        assertThat(decision.action()).isEqualTo(Action.none);
        assertThat(decision.targetReplicas()).isEqualTo(2);
    }

    @Test
    void atBoundWhenAlreadyAtLimit() {
        PolicyLab lab = new PolicyLab();
        lab.quota(4, 1_000_000);
        lab.sparkUsage("s", 4, 1, 6, 3.0, 3_000);
        Decision decision = lab.decide().get("s");
        assertThat(decision.action()).isEqualTo(Action.none);
        assertThat(decision.reason()).isEqualTo(Reason.atBound);
        assertThat(decision.targetReplicas()).isEqualTo(4);
    }

    private static PolicyLab busyMemory(PolicyLab lab) {
        List<Sample> samples = List.of(
                new Sample(lab.now.minus(Duration.ofMinutes(3)), 10_000, 0.1),
                new Sample(lab.now.minus(Duration.ofMinutes(2)), 10_000, 0.1),
                new Sample(lab.now.minus(Duration.ofMinutes(1)), 10_000, 0.1));
        lab.spark("a", 1, 1, 2, samples, null);
        lab.spark("b", 1, 1, 2, samples, null);
        return lab;
    }

    private static long predictedPair(PolicyLab lab) {
        double one = MemoryPredictor.predictedBytes(List.of(10_000L, 10_000L, 10_000L), 1.2).orElseThrow();
        return (long) Math.ceil(one * 2);
    }

    private static List<Sample> twoSamples(PolicyLab lab) {
        return List.of(
                new Sample(lab.now.minus(Duration.ofMinutes(2)), 100, 0.1),
                new Sample(lab.now.minus(Duration.ofMinutes(1)), 100, 0.1));
    }

    private static List<Sample> idleSamples(PolicyLab lab, Duration age) {
        return List.of(
                new Sample(lab.now.minus(age), 100, 0.1),
                new Sample(lab.now.minus(age.dividedBy(2)), 100, 0.1),
                new Sample(lab.now.minus(Duration.ofSeconds(5)), 100, 0.1));
    }
}
