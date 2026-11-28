package moirai;

import moirai.model.AdmitResult;
import moirai.model.ClusterCapacity;
import moirai.model.Engine;
import moirai.model.Job;
import moirai.model.Observation;
import moirai.model.Placement;
import moirai.model.SparkObservation;
import moirai.model.TenantQuota;
import moirai.submit.AdmissionRequest;
import moirai.submit.AdmissionService;
import moirai.submit.RunningShare;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class AdmitLab {
    public double podCpu = 1;
    public long podMemory = 1_000;
    public double quotaCpu = 10;
    public long quotaMemory = 1_000_000;
    public double capacityCpu = 100;
    public long capacityMemory = 10_000_000;
    public double overcommit = 1.5;
    public int defaultReplicas = 2;
    public boolean requestFits = true;
    public boolean defaultFits = true;
    public double weight = 1;
    public String tenant = "team-a";
    public int queuePosition = 1;
    public final List<RunningShare> running = new ArrayList<>();
    final Map<String, Observation> observations = new LinkedHashMap<>();
    Long lagThreshold = 100L;

    public AdmitResult admit() {
        return new AdmissionService().admit(new AdmissionRequest(
                tenant,
                Engine.spark,
                weight,
                podCpu,
                podMemory,
                defaultReplicas,
                overcommit,
                new TenantQuota(tenant, quotaCpu, quotaMemory),
                new ClusterCapacity(capacityCpu, capacityMemory),
                new Placement(requestFits, defaultFits),
                List.copyOf(running),
                Map.copyOf(observations),
                lagThreshold,
                queuePosition));
    }

    public void running(String id, String tenantName, double cpu, long memory) {
        running.add(new RunningShare(id, tenantName, Engine.spark, 1, cpu, memory, 1, 1));
    }

    public void demanding(String id, String tenantName, double weight) {
        running.add(new RunningShare(
                id,
                tenantName,
                Engine.spark,
                weight,
                podCpu,
                podMemory,
                Job.REQUEST_REPLICAS,
                Job.REQUEST_REPLICAS));
        observations.put(id, new Observation(
                id, List.of(), 0L, 0.0, false, 0, new SparkObservation(1, Job.REQUEST_REPLICAS), null));
    }
}
