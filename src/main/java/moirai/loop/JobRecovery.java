package moirai.loop;

import moirai.config.MoiraiProperties;
import moirai.k8s.ClusterView;
import moirai.k8s.ResourceFormula;
import moirai.model.ClusterCapacity;
import moirai.model.Job;
import moirai.model.ManagedWorkload;
import moirai.model.Phase;
import moirai.model.TenantQuota;
import moirai.submit.JobStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;

@Component
public final class JobRecovery implements ApplicationRunner {
    private static final Logger log = LoggerFactory.getLogger(JobRecovery.class);

    private final ClusterView cluster;
    private final JobStore store;
    private final MoiraiProperties properties;

    public JobRecovery(ClusterView cluster, JobStore store, MoiraiProperties properties) {
        this.cluster = cluster;
        this.store = store;
        this.properties = properties;
    }

    @Override
    public void run(ApplicationArguments args) {
        restore();
    }

    public void restore() {
        List<ManagedWorkload> workloads;
        try {
            workloads = cluster.listManagedWorkloads();
        } catch (UnsupportedOperationException ex) {
            log.warn("{}", ex.getMessage());
            return;
        }
        ClusterCapacity capacity = null;
        try {
            capacity = cluster.capacity();
        } catch (RuntimeException ex) {
            log.warn("capacity was not read during recovery: {}", ex.getMessage());
        }
        List<Job> restored = new ArrayList<>();
        for (ManagedWorkload workload : workloads) {
            Job job = Job.restored(workload);
            if (capacity != null && (job.phase() == Phase.running || job.phase() == Phase.queued)) {
                try {
                    Optional<TenantQuota> quota = cluster.quota(job.tenant());
                    if (quota.isPresent()) {
                        job.setLimitReplicas(ResourceFormula.limitFor(
                                quota.get(),
                                capacity,
                                properties.getCpuOvercommit(),
                                job.podCpu(),
                                job.podMemory()));
                    }
                } catch (RuntimeException ex) {
                    log.warn("quota was not read for {}: {}", job.tenant(), ex.getMessage());
                }
            }
            restored.add(job);
        }
        restored.sort(Comparator.comparing(Job::submittedAt).thenComparing(Job::id));
        store.replaceAll(restored);
    }
}
