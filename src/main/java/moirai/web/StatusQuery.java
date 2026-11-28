package moirai.web;

import moirai.config.MoiraiProperties;
import moirai.k8s.ClusterView;
import moirai.k8s.ResourceFormula;
import moirai.model.ClusterCapacity;
import moirai.model.Job;
import moirai.model.Phase;
import moirai.model.TenantQuota;
import moirai.submit.JobStore;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

public final class StatusQuery {
    private final ClusterView cluster;
    private final JobStore store;
    private final MoiraiProperties properties;

    public StatusQuery(ClusterView cluster, JobStore store, MoiraiProperties properties) {
        this.cluster = cluster;
        this.store = store;
        this.properties = properties;
    }

    public StatusResponse status() {
        List<TenantQuota> tenants = cluster.tenants();
        ClusterCapacity capacity = cluster.capacity();
        List<TenantStatus> tenantViews = new ArrayList<>();
        for (TenantQuota tenant : tenants) {
            tenantViews.add(new TenantStatus(
                    tenant.name(),
                    tenant.quotaCpu(),
                    tenant.quotaMemory(),
                    ResourceFormula.qCpu(tenant.quotaCpu(), capacity.capacityCpu(), properties.getCpuOvercommit()),
                    ResourceFormula.qMemory(tenant.quotaMemory(), capacity.capacityMemory())));
        }
        List<Job> jobs = new ArrayList<>(store.all());
        jobs.sort(Comparator.comparing(Job::submittedAt).thenComparing(Job::id));
        List<JobStatus> jobViews = new ArrayList<>();
        for (Job job : jobs) {
            Integer queuePosition = job.phase() == Phase.queued ? store.queuePosition(job.id()) : null;
            jobViews.add(new JobStatus(
                    job.id(),
                    job.tenant(),
                    job.engine(),
                    job.weight(),
                    job.requestReplicas(),
                    job.allocationReplicas(),
                    job.limitReplicas(),
                    job.usageCpu(),
                    job.usageMemory(),
                    job.phase(),
                    queuePosition));
        }
        return new StatusResponse(tenantViews, jobViews);
    }
}
