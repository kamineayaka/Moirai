package moirai.loop;

import moirai.config.MoiraiProperties;
import moirai.k8s.ClusterReadException;
import moirai.k8s.ClusterView;
import moirai.k8s.ResourceFormula;
import moirai.model.Action;
import moirai.model.ApplyResult;
import moirai.model.ApplyStatus;
import moirai.model.ClusterCapacity;
import moirai.model.Decision;
import moirai.model.Engine;
import moirai.model.Job;
import moirai.model.Observation;
import moirai.model.Phase;
import moirai.model.Sample;
import moirai.model.TenantQuota;
import moirai.submit.JobStore;
import moirai.submit.SubmissionService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;

import java.time.Clock;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

public final class AllocationScheduler {
    private static final Logger log = LoggerFactory.getLogger(AllocationScheduler.class);

    private final SubmissionService submissions;
    private final JobStore store;
    private final ClusterView cluster;
    private final MetricsClient metrics;
    private final AllocationPolicy policy;
    private final SparkAdapter sparkAdapter;
    private final FlinkAdapter flinkAdapter;
    private final MoiraiProperties properties;
    private final Clock clock;
    private final AtomicBoolean inTick = new AtomicBoolean();

    public AllocationScheduler(
            SubmissionService submissions,
            JobStore store,
            ClusterView cluster,
            MetricsClient metrics,
            AllocationPolicy policy,
            SparkAdapter sparkAdapter,
            FlinkAdapter flinkAdapter,
            MoiraiProperties properties,
            Clock clock) {
        this.submissions = submissions;
        this.store = store;
        this.cluster = cluster;
        this.metrics = metrics;
        this.policy = policy;
        this.sparkAdapter = sparkAdapter;
        this.flinkAdapter = flinkAdapter;
        this.properties = properties;
        this.clock = clock;
    }

    @Scheduled(fixedDelayString = "${moirai.scheduler-delay-ms:15000}")
    public void tick() {
        if (!inTick.compareAndSet(false, true)) {
            return;
        }
        try {
            Set<String> admitted = submissions.retryQueued();
            scale(admitted);
        } finally {
            inTick.set(false);
        }
    }

    private void scale(Set<String> admittedThisTick) {
        List<Job> running = store.running().stream()
                .filter(job -> job.phase() == Phase.running)
                .filter(job -> !admittedThisTick.contains(job.id()))
                .toList();
        if (running.isEmpty()) {
            return;
        }
        ClusterCapacity capacity;
        try {
            capacity = cluster.capacity();
        } catch (ClusterReadException | UnsupportedOperationException ex) {
            return;
        }
        Integer schedulable = readSchedulable();
        Map<String, TenantQuota> quotas = new HashMap<>();
        Set<String> unread = new HashSet<>();
        for (Job job : running) {
            if (quotas.containsKey(job.tenant()) || unread.contains(job.tenant())) {
                continue;
            }
            try {
                cluster.quota(job.tenant()).ifPresentOrElse(
                        quota -> quotas.put(job.tenant(), quota),
                        () -> unread.add(job.tenant()));
            } catch (ClusterReadException | UnsupportedOperationException ex) {
                unread.add(job.tenant());
            }
        }
        for (Job job : running) {
            TenantQuota quota = quotas.get(job.tenant());
            if (quota != null) {
                job.setLimitReplicas(ResourceFormula.limitFor(
                        quota, capacity, properties.getCpuOvercommit(), job.podCpu(), job.podMemory()));
            }
        }

        Map<String, Observation> observations = new HashMap<>();
        boolean memoryPressure = false;
        for (Job job : running) {
            if (unread.contains(job.tenant()) || !quotas.containsKey(job.tenant())) {
                continue;
            }
            try {
                Observation observation = metrics.collect(job, properties.getMetricsTimeout());
                job.addSample(new Sample(
                        clock.instant(), observation.memoryWorkingSetBytes(), observation.cpuUsage()));
                job.retainSamplesAtOrAfter(clock.instant().minus(properties.getSampleRetention()));
                job.recordObservation(observation);
                observations.put(job.id(), observation);
                if (observation.memoryPressure()) {
                    memoryPressure = true;
                }
            } catch (RuntimeException ex) {
                log.debug("metrics failed for {}: {}", job.id(), ex.getMessage());
            }
        }

        List<PolicyJob> snapshots = new ArrayList<>();
        for (Job job : running) {
            snapshots.add(PolicyJob.from(job));
        }
        List<Decision> decisions = policy.decide(new PolicyRequest(
                snapshots,
                observations,
                quotas,
                capacity,
                properties.policySettings(),
                clock.instant(),
                memoryPressure,
                schedulable));
        for (Decision decision : decisions) {
            if (decision.action() == Action.none) {
                continue;
            }
            Job job = store.find(decision.jobId()).orElse(null);
            if (job == null) {
                continue;
            }
            ApplyResult result = apply(job, decision, observations.get(job.id()));
            if (result.status() == ApplyStatus.applied) {
                job.setAllocationReplicas(result.appliedReplicas());
                job.setLastAllocationChangeAt(clock.instant());
            }
        }
    }

    private ApplyResult apply(Job job, Decision decision, Observation observation) {
        if (job.engine() == Engine.spark) {
            return sparkAdapter.applySpark(job, decision);
        }
        boolean checkpoint = observation != null
                && observation.flink() != null
                && observation.flink().checkpointSucceeded();
        return flinkAdapter.applyFlink(job, decision, checkpoint);
    }

    private Integer readSchedulable() {
        try {
            return cluster.schedulableReplicas();
        } catch (ClusterReadException | UnsupportedOperationException ex) {
            return null;
        }
    }
}
