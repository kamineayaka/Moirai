package moirai.loop;

import moirai.k8s.ResourceFormula;
import moirai.model.Action;
import moirai.model.Decision;
import moirai.model.Engine;
import moirai.model.FlinkObservation;
import moirai.model.Observation;
import moirai.model.Reason;
import moirai.model.Sample;
import moirai.model.TenantQuota;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public final class AllocationPolicy {

    public List<Decision> decide(PolicyRequest request) {
        Map<String, Double> predicted = predictions(request);
        boolean complete = request.jobs().stream().allMatch(job -> predicted.containsKey(job.id()));
        double sum = predicted.values().stream().mapToDouble(Double::doubleValue).sum();
        boolean memoryRoom = complete && sum <= request.cluster().capacityMemory();
        List<Decision> decisions = new ArrayList<>();
        for (PolicyJob job : request.jobs()) {
            decisions.add(decideJob(job, request, memoryRoom));
        }
        return decisions;
    }

    private Map<String, Double> predictions(PolicyRequest request) {
        Map<String, Double> predicted = new HashMap<>();
        for (PolicyJob job : request.jobs()) {
            if (!request.observations().containsKey(job.id())) {
                continue;
            }
            List<Sample> samples = SampleWindow.within(job.samples(), request.now(), request.settings().sampleRetention());
            List<Long> workingSets = samples.stream().map(Sample::memoryWorkingSetBytes).toList();
            MemoryPredictor.predictedBytes(workingSets, request.settings().memoryPredictionFactor())
                    .ifPresent(value -> predicted.put(job.id(), value));
        }
        return predicted;
    }

    private Decision decideJob(PolicyJob job, PolicyRequest request, boolean memoryRoom) {
        PolicySettings settings = request.settings();
        TenantQuota quota = request.quotas().get(job.tenant());
        if (quota == null) {
            return Decision.none(job.id(), job.allocationReplicas());
        }
        int limit = ResourceFormula.limitFor(
                quota, request.cluster(), settings.cpuOvercommit(), job.podCpu(), job.podMemory());
        Observation observation = request.observations().get(job.id());
        List<Sample> samples = SampleWindow.within(job.samples(), request.now(), settings.sampleRetention());

        if (flinkUnaligned(job, observation)) {
            return Decision.none(job.id(), job.allocationReplicas());
        }

        boolean cooling = cooling(job, request.now(), settings);
        if (job.allocationReplicas() > limit && !cooling) {
            int target = limit >= job.requestReplicas() ? limit : job.requestReplicas();
            return new Decision(job.id(), target, Action.scaleDown, Reason.atBound);
        }
        if (observation == null) {
            return Decision.none(job.id(), job.allocationReplicas());
        }

        int desired = desiredTarget(job, request, limit, observation);
        int clamped = ResourceFormula.clamp(desired, job.requestReplicas(), Math.max(job.requestReplicas(), limit));
        int capped = capScaleUp(job, clamped, request.schedulableReplicas());
        boolean needs = Demand.needsMore(job.engine(), observation, settings.flinkLagThreshold());
        boolean idle = IdleWindow.exceeded(
                samples, job.allocationReplicas(), job.podCpu(), job.podMemory(), request.now(), settings.idleWindow());
        int usageTarget = ResourceFormula.clamp(
                UsageReplicas.fromUsage(
                        observation.cpuUsage(), observation.memoryWorkingSetBytes(), job.podCpu(), job.podMemory()),
                job.requestReplicas(),
                Math.max(job.requestReplicas(), limit));
        boolean flinkLagOk = scaleDownLagOk(job, observation, settings);
        boolean cpuOnly = job.engine() == Engine.flink && IdleWindow.cpuLowMemoryNot(
                observation.cpuUsage(),
                observation.memoryWorkingSetBytes(),
                job.allocationReplicas(),
                job.podCpu(),
                job.podMemory());
        boolean samplesAllowUp = samples.size() >= settings.minSamplesToScaleUp();
        boolean tenantAllows = withinTenant(job, capped, request, quota);
        boolean shapeUp = capped > job.allocationReplicas()
                && needs
                && samplesAllowUp
                && tenantAllows
                && !cooling
                && capped <= limit;

        if (shapeUp && request.memoryPressure()) {
            return Decision.none(job.id(), job.allocationReplicas(), Reason.memoryPressure);
        }
        if (shapeUp && !memoryRoom) {
            return Decision.none(job.id(), job.allocationReplicas());
        }
        if (shapeUp) {
            return new Decision(job.id(), capped, Action.scaleUp, scaleUpReason(job, observation));
        }

        int downTo = clamped < job.allocationReplicas() ? clamped : usageTarget;
        boolean lower = downTo < job.allocationReplicas();
        boolean wantDown = job.allocationReplicas() > job.requestReplicas()
                && lower
                && (clamped < job.allocationReplicas() || idle)
                && flinkLagOk
                && !cpuOnly
                && !cooling;
        if (wantDown) {
            Reason reason = idle && clamped >= job.allocationReplicas()
                    ? Reason.idle
                    : (needs && clamped < job.allocationReplicas() ? Reason.belowFairShare : null);
            return new Decision(job.id(), downTo, Action.scaleDown, reason);
        }

        Reason bound = null;
        if (needs && job.allocationReplicas() >= limit && clamped <= job.allocationReplicas()) {
            bound = Reason.atBound;
        } else if (job.allocationReplicas() <= job.requestReplicas() && desired < job.requestReplicas()) {
            bound = Reason.atBound;
        }
        return Decision.none(job.id(), job.allocationReplicas(), bound);
    }

    private static int capScaleUp(PolicyJob job, int target, Integer schedulableReplicas) {
        if (target <= job.allocationReplicas()) {
            return target;
        }
        if (schedulableReplicas == null) {
            return job.allocationReplicas();
        }
        return Math.min(target, job.allocationReplicas() + Math.max(0, schedulableReplicas));
    }

    private static boolean flinkUnaligned(PolicyJob job, Observation observation) {
        if (job.engine() != Engine.flink || observation == null) {
            return false;
        }
        FlinkObservation flink = observation.flink();
        return flink == null || flink.runningTaskManagers() != job.allocationReplicas();
    }

    private static boolean cooling(PolicyJob job, Instant now, PolicySettings settings) {
        if (job.lastAllocationChangeAt() == null) {
            return false;
        }
        Duration cooldown = job.engine() == Engine.spark ? settings.sparkCooldown() : settings.flinkCooldown();
        return Duration.between(job.lastAllocationChangeAt(), now).compareTo(cooldown) < 0;
    }

    private static boolean scaleDownLagOk(PolicyJob job, Observation observation, PolicySettings settings) {
        if (job.engine() != Engine.flink) {
            return true;
        }
        if (observation.flink() == null || settings.flinkScaleDownLagThreshold() == null) {
            return false;
        }
        return observation.flink().consumerLag() < settings.flinkScaleDownLagThreshold();
    }

    private static Reason scaleUpReason(PolicyJob job, Observation observation) {
        if (job.engine() == Engine.spark) {
            return Reason.pendingTasks;
        }
        if (observation.flink() != null && observation.flink().backpressure()) {
            return Reason.backpressure;
        }
        return Reason.consumerLag;
    }

    private int desiredTarget(PolicyJob job, PolicyRequest request, int limit, Observation observation) {
        if (!Demand.needsMore(job.engine(), observation, request.settings().flinkLagThreshold())) {
            return UsageReplicas.fromUsage(
                    observation.cpuUsage(), observation.memoryWorkingSetBytes(), job.podCpu(), job.podMemory());
        }
        List<PolicyJob> tenantJobs = request.jobs().stream()
                .filter(peer -> peer.tenant().equals(job.tenant()))
                .toList();
        double sumWeight = 0;
        double sumRequestCpu = 0;
        long sumRequestMemory = 0;
        for (PolicyJob peer : tenantJobs) {
            sumRequestCpu += peer.requestReplicas() * peer.podCpu();
            sumRequestMemory += (long) peer.requestReplicas() * peer.podMemory();
            Observation peerObservation = request.observations().get(peer.id());
            if (alignedForShare(peer, peerObservation)
                    && Demand.needsMore(peer.engine(), peerObservation, request.settings().flinkLagThreshold())) {
                sumWeight += peer.weight();
            }
        }
        TenantQuota quota = request.quotas().get(job.tenant());
        double qCpu = ResourceFormula.qCpu(
                quota.quotaCpu(), request.cluster().capacityCpu(), request.settings().cpuOvercommit());
        long qMemory = ResourceFormula.qMemory(quota.quotaMemory(), request.cluster().capacityMemory());
        int cpuShare = FairShare.raw(
                job.requestReplicas(), job.weight(), sumWeight, qCpu - sumRequestCpu, job.podCpu());
        int memoryShare = FairShare.raw(
                job.requestReplicas(),
                job.weight(),
                sumWeight,
                (double) (qMemory - sumRequestMemory),
                (double) job.podMemory());
        return Math.min(cpuShare, memoryShare);
    }

    private static boolean alignedForShare(PolicyJob peer, Observation observation) {
        if (peer.engine() != Engine.flink) {
            return true;
        }
        if (observation == null || observation.flink() == null) {
            return false;
        }
        return observation.flink().runningTaskManagers() == peer.allocationReplicas();
    }

    private boolean withinTenant(PolicyJob job, int targetReplicas, PolicyRequest request, TenantQuota quota) {
        double qCpu = ResourceFormula.qCpu(
                quota.quotaCpu(), request.cluster().capacityCpu(), request.settings().cpuOvercommit());
        long qMemory = ResourceFormula.qMemory(quota.quotaMemory(), request.cluster().capacityMemory());
        double cpu = targetReplicas * job.podCpu();
        long memory = (long) targetReplicas * job.podMemory();
        for (PolicyJob other : request.jobs()) {
            if (other.id().equals(job.id()) || !other.tenant().equals(job.tenant())) {
                continue;
            }
            cpu += other.allocationReplicas() * other.podCpu();
            memory += (long) other.allocationReplicas() * other.podMemory();
        }
        return cpu <= qCpu && memory <= qMemory;
    }
}
