package moirai.submit;

import moirai.config.MoiraiProperties;
import moirai.k8s.ClusterReadException;
import moirai.k8s.ClusterView;
import moirai.model.AdmitResult;
import moirai.model.ClusterCapacity;
import moirai.model.Engine;
import moirai.model.Job;
import moirai.model.Observation;
import moirai.model.Phase;
import moirai.model.Placement;
import moirai.model.TenantQuota;

import java.math.BigDecimal;
import java.time.Clock;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

public final class SubmissionService {
    static final String TENANT_ERROR =
            "tenant is missing a namespace or a ResourceQuota with requests.cpu and requests.memory";

    private final AdmissionService admission;
    private final ResourceBuilder resources;
    private final ClusterJobClient clusterJobs;
    private final ClusterView cluster;
    private final JobStore store;
    private final MoiraiProperties properties;
    private final Clock clock;

    public SubmissionService(
            AdmissionService admission,
            ResourceBuilder resources,
            ClusterJobClient clusterJobs,
            ClusterView cluster,
            JobStore store,
            MoiraiProperties properties,
            Clock clock) {
        this.admission = admission;
        this.resources = resources;
        this.clusterJobs = clusterJobs;
        this.cluster = cluster;
        this.store = store;
        this.properties = properties;
        this.clock = clock;
    }

    public SubmitOutcome submit(SubmitCommand command) {
        Engine engine = Engine.parse(command.engine());
        if (engine == null) {
            return SubmitOutcome.error(400, "engine must be spark or flink");
        }
        String tenant = command.tenant() == null ? "" : command.tenant().trim();
        if (tenant.isEmpty()) {
            return SubmitOutcome.error(400, TENANT_ERROR);
        }
        Double weight = resolveWeight(command.weight());
        if (weight == null) {
            return SubmitOutcome.error(400, "weight must be at least 1");
        }
        byte[] script = command.script() == null ? new byte[0] : command.script();
        if (script.length == 0) {
            return SubmitOutcome.error(400, "script is empty");
        }
        SubmitOutcome configError = requirePodConfig();
        if (configError != null) {
            return configError;
        }

        boolean namespaceExists;
        Optional<TenantQuota> quota;
        ClusterCapacity capacity;
        Placement placement;
        try {
            namespaceExists = cluster.namespaceExists(tenant);
            if (!namespaceExists) {
                return SubmitOutcome.error(400, TENANT_ERROR);
            }
            quota = cluster.quota(tenant);
            capacity = cluster.capacity();
            placement = cluster.placement(properties.getDefaultReplicas());
        } catch (ClusterReadException | UnsupportedOperationException ex) {
            return SubmitOutcome.error(503, "quota read failed");
        }
        if (quota.isEmpty()) {
            return SubmitOutcome.error(400, TENANT_ERROR);
        }

        List<Job> queued = store.queued();
        int queuePosition = queued.size() + 1;
        AdmitResult result = admission.admit(admissionRequest(
                tenant, engine, weight, quota.get(), capacity, placement, queuePosition));
        String id = UUID.randomUUID().toString();
        String fileName = baseName(command.scriptFileName());
        if (!result.accepted()) {
            Job job = Job.create(
                    id,
                    tenant,
                    engine,
                    weight,
                    properties.getPodCpu(),
                    properties.getPodMemoryBytes(),
                    clock.instant(),
                    fileName,
                    script,
                    result.limitReplicas(),
                    Phase.queued,
                    0);
            store.add(job);
            return SubmitOutcome.ok(new SubmitOutcome.Accepted(
                    id, Phase.queued, null, result.limitReplicas(), store.queuePosition(id)));
        }

        Job job = Job.create(
                id,
                tenant,
                engine,
                weight,
                properties.getPodCpu(),
                properties.getPodMemoryBytes(),
                clock.instant(),
                fileName,
                script,
                result.limitReplicas(),
                Phase.queued,
                0);
        try {
            clusterJobs.create(resources.build(job, result.initialReplicas()));
        } catch (UnsupportedOperationException ex) {
            return SubmitOutcome.error(500, ex.getMessage());
        }
        job.markRunning(result.initialReplicas(), result.limitReplicas());
        store.add(job);
        return SubmitOutcome.ok(new SubmitOutcome.Accepted(
                id, Phase.running, result.initialReplicas(), result.limitReplicas(), null));
    }

    public Set<String> retryQueued() {
        Set<String> admitted = new LinkedHashSet<>();
        for (Job job : store.queued()) {
            AdmitResult result;
            try {
                result = admitStored(job);
            } catch (ClusterReadException | UnsupportedOperationException ex) {
                continue;
            }
            if (result == null) {
                continue;
            }
            job.setLimitReplicas(result.limitReplicas());
            if (!result.accepted()) {
                continue;
            }
            try {
                clusterJobs.create(resources.build(job, result.initialReplicas()));
            } catch (RuntimeException ex) {
                continue;
            }
            job.markRunning(result.initialReplicas(), result.limitReplicas());
            admitted.add(job.id());
        }
        return admitted;
    }

    private AdmitResult admitStored(Job job) {
        if (!cluster.namespaceExists(job.tenant())) {
            return null;
        }
        Optional<TenantQuota> quota = cluster.quota(job.tenant());
        if (quota.isEmpty()) {
            return null;
        }
        if (properties.getDefaultReplicas() == null) {
            return null;
        }
        ClusterCapacity capacity = cluster.capacity();
        Placement placement = cluster.placement(properties.getDefaultReplicas());
        return admission.admit(admissionRequest(
                job.tenant(),
                job.engine(),
                job.weight(),
                quota.get(),
                capacity,
                placement,
                store.queuePosition(job.id()),
                job.podCpu(),
                job.podMemory()));
    }

    private AdmissionRequest admissionRequest(
            String tenant,
            Engine engine,
            double weight,
            TenantQuota quota,
            ClusterCapacity capacity,
            Placement placement,
            int queuePosition) {
        return admissionRequest(
                tenant,
                engine,
                weight,
                quota,
                capacity,
                placement,
                queuePosition,
                properties.getPodCpu(),
                properties.getPodMemoryBytes());
    }

    private AdmissionRequest admissionRequest(
            String tenant,
            Engine engine,
            double weight,
            TenantQuota quota,
            ClusterCapacity capacity,
            Placement placement,
            int queuePosition,
            double podCpu,
            long podMemory) {
        Map<String, Observation> observations = new HashMap<>();
        List<RunningShare> running = store.running().stream().map(job -> {
            Observation latest = job.latestObservation();
            if (latest != null) {
                observations.put(job.id(), latest);
            }
            return RunningShare.from(job);
        }).toList();
        return new AdmissionRequest(
                tenant,
                engine,
                weight,
                podCpu,
                podMemory,
                properties.getDefaultReplicas(),
                properties.getCpuOvercommit(),
                quota,
                capacity,
                placement,
                running,
                observations,
                properties.getFlinkLagThreshold(),
                queuePosition);
    }

    private SubmitOutcome requirePodConfig() {
        if (properties.getPodCpu() == null || !(properties.getPodCpu() > 0)) {
            return SubmitOutcome.error(503, "moirai.pod-cpu is not configured");
        }
        if (properties.getPodMemoryBytes() == null || properties.getPodMemoryBytes() <= 0) {
            return SubmitOutcome.error(503, "moirai.pod-memory-bytes is not configured");
        }
        if (properties.getDefaultReplicas() == null) {
            return SubmitOutcome.error(503, "moirai.default-replicas is not configured");
        }
        if (properties.getDefaultReplicas() < 1) {
            return SubmitOutcome.error(503, "moirai.default-replicas must be at least 1");
        }
        return null;
    }

    private Double resolveWeight(String raw) {
        if (raw == null || raw.isBlank()) {
            return properties.getDefaultWeight();
        }
        BigDecimal parsed;
        try {
            parsed = new BigDecimal(raw.trim());
        } catch (NumberFormatException ex) {
            return null;
        }
        if (parsed.compareTo(BigDecimal.ONE) < 0) {
            return null;
        }
        double value = parsed.doubleValue();
        if (!Double.isFinite(value)) {
            return null;
        }
        return value;
    }

    private static String baseName(String fileName) {
        if (fileName == null || fileName.isBlank()) {
            return "script";
        }
        int slash = Math.max(fileName.lastIndexOf('/'), fileName.lastIndexOf('\\'));
        String base = slash >= 0 ? fileName.substring(slash + 1) : fileName;
        return base.isBlank() ? "script" : base;
    }
}
