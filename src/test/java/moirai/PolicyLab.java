package moirai;

import moirai.config.MoiraiProperties;
import moirai.loop.AllocationPolicy;
import moirai.loop.PolicyJob;
import moirai.loop.PolicyRequest;
import moirai.loop.PolicySettings;
import moirai.model.ClusterCapacity;
import moirai.model.Decision;
import moirai.model.Engine;
import moirai.model.FlinkObservation;
import moirai.model.Observation;
import moirai.model.Sample;
import moirai.model.SparkObservation;
import moirai.model.TenantQuota;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class PolicyLab {
    public final Instant now = Instant.parse("2026-11-28T00:00:00Z");
    public PolicySettings settings = new MoiraiProperties().policySettings().withThresholds(100L, 10L);
    public final String tenant = "team-a";
    public double podCpu = 1;
    public long podMemory = 1_000;
    public double quotaCpu = 10;
    public long quotaMemory = 1_000_000;
    public double capacityCpu = 100;
    public long capacityMemory = 10_000_000;
    public boolean pressure;
    public Integer schedulable = 100;
    final Map<String, TenantQuota> quotas = new LinkedHashMap<>();
    final List<PolicyJob> jobs = new ArrayList<>();
    final Map<String, Observation> observations = new LinkedHashMap<>();

    public PolicyLab() {
        quotas.put(tenant, new TenantQuota(tenant, quotaCpu, quotaMemory));
    }

    public void quota(double cpu, long memory) {
        quotaCpu = cpu;
        quotaMemory = memory;
        quotas.put(tenant, new TenantQuota(tenant, cpu, memory));
    }

    public List<Sample> quietSamples() {
        return List.of(
                new Sample(now.minus(Duration.ofMinutes(3)), 100, 0.1),
                new Sample(now.minus(Duration.ofMinutes(2)), 100, 0.1),
                new Sample(now.minus(Duration.ofMinutes(1)), 100, 0.1));
    }

    public void spark(String id, int allocation, double weight, long pending) {
        spark(id, allocation, weight, pending, quietSamples(), null);
    }

    public void spark(String id, int allocation, double weight, long pending, List<Sample> samples, Instant lastChange) {
        jobs.add(job(id, Engine.spark, allocation, weight, samples, lastChange));
        Sample latest = samples.get(samples.size() - 1);
        observations.put(id, new Observation(
                id,
                samples,
                latest.memoryWorkingSetBytes(),
                latest.cpuUsage(),
                false,
                0,
                new SparkObservation(pending, allocation == 0 ? 0 : 1),
                null));
    }

    public void sparkUsage(String id, int allocation, double weight, long pending, double cpu, long memory) {
        List<Sample> samples = List.of(
                new Sample(now.minus(Duration.ofMinutes(3)), memory, cpu),
                new Sample(now.minus(Duration.ofMinutes(2)), memory, cpu),
                new Sample(now.minus(Duration.ofMinutes(1)), memory, cpu));
        jobs.add(job(id, Engine.spark, allocation, weight, samples, null));
        observations.put(id, new Observation(
                id, samples, memory, cpu, false, 0, new SparkObservation(pending, 99), null));
    }

    public void sparkWithoutMetrics(String id, int allocation) {
        jobs.add(job(id, Engine.spark, allocation, 1, List.of(), null));
    }

    public void flinkWithoutMetrics(String id, int allocation) {
        jobs.add(job(id, Engine.flink, allocation, 1, List.of(), null));
    }

    public void sparkIn(String tenantName, String id, int allocation, double weight, long pending) {
        quotas.putIfAbsent(tenantName, new TenantQuota(tenantName, quotaCpu, quotaMemory));
        List<Sample> samples = quietSamples();
        jobs.add(new PolicyJob(
                id, tenantName, Engine.spark, weight, podCpu, podMemory, 1, allocation, 1,
                now.minus(Duration.ofHours(2)), null, samples));
        Sample latest = samples.get(samples.size() - 1);
        observations.put(id, new Observation(
                id, samples, latest.memoryWorkingSetBytes(), latest.cpuUsage(), false, 0,
                new SparkObservation(pending, 1), null));
    }

    public void flink(String id, int allocation, double weight, boolean backpressure, long lag, int taskManagers, boolean checkpoint) {
        flink(id, allocation, weight, backpressure, lag, taskManagers, checkpoint, quietSamples(), null, 0.1, 100);
    }

    public void flink(
            String id,
            int allocation,
            double weight,
            boolean backpressure,
            long lag,
            int taskManagers,
            boolean checkpoint,
            List<Sample> samples,
            Instant lastChange,
            double cpu,
            long memory) {
        jobs.add(job(id, Engine.flink, allocation, weight, samples, lastChange));
        observations.put(id, new Observation(
                id,
                samples,
                memory,
                cpu,
                false,
                0,
                null,
                new FlinkObservation(backpressure, lag, taskManagers, checkpoint)));
    }

    public Map<String, Decision> decide() {
        List<Decision> decisions = new AllocationPolicy().decide(new PolicyRequest(
                List.copyOf(jobs),
                Map.copyOf(observations),
                Map.copyOf(quotas),
                new ClusterCapacity(capacityCpu, capacityMemory),
                settings,
                now,
                pressure,
                schedulable));
        Map<String, Decision> byId = new LinkedHashMap<>();
        for (Decision decision : decisions) {
            byId.put(decision.jobId(), decision);
        }
        return byId;
    }

    private PolicyJob job(
            String id,
            Engine engine,
            int allocation,
            double weight,
            List<Sample> samples,
            Instant lastChange) {
        return new PolicyJob(
                id,
                tenant,
                engine,
                weight,
                podCpu,
                podMemory,
                1,
                allocation,
                1,
                now.minus(Duration.ofHours(2)),
                lastChange,
                samples);
    }
}
