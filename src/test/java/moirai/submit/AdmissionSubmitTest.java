package moirai.submit;

import moirai.config.MoiraiProperties;
import moirai.k8s.FakeClusterView;
import moirai.model.Engine;
import moirai.model.Job;
import moirai.model.Phase;
import moirai.model.TenantQuota;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class AdmissionSubmitTest {
    private final Instant start = Instant.parse("2026-01-01T00:00:00Z");

    @Test
    void queuedWorkIsOutsideTheRequestSumUntilItIsRunning() {
        FakeClusterView cluster = cluster(2);
        JobStore store = new JobStore();
        RecordingClusterJobClient jobs = new RecordingClusterJobClient();
        SubmissionService service = service(cluster, store, jobs, 2, start.plusSeconds(10));
        Job running = job("running", "team-a", start, Phase.running, 8);
        Job queued = job("queued", "team-a", start.plusSeconds(1), Phase.queued, 0);
        store.add(running);
        store.add(queued);

        SubmitOutcome first = service.submit(command("team-a"));
        assertThat(first.status()).isEqualTo(202);
        assertThat(first.accepted().phase()).isEqualTo(Phase.running);
        assertThat(first.accepted().initialReplicas()).isEqualTo(1);
        assertThat(jobs.created).hasSize(1);
        assertThat(((SparkJobSpec) jobs.created.get(0)).executorInstances()).isEqualTo(1);
        assertThat(running.requestReplicas()).isEqualTo(1);
        assertThat(running.allocationReplicas()).isEqualTo(8);
        assertThat(queued.phase()).isEqualTo(Phase.queued);

        SubmitOutcome second = service.submit(command("team-a"));
        assertThat(second.accepted().phase()).isEqualTo(Phase.queued);
        assertThat(second.accepted().initialReplicas()).isNull();
        assertThat(second.accepted().queuePosition()).isEqualTo(2);
        assertThat(jobs.created).hasSize(1);
        assertThat(store.queuePosition(queued.id())).isEqualTo(1);
    }

    @Test
    void retriesQueuedJobsInSubmitTimeOrder() {
        FakeClusterView cluster = cluster(1);
        JobStore store = new JobStore();
        RecordingClusterJobClient jobs = new RecordingClusterJobClient();
        SubmissionService service = service(cluster, store, jobs, 1, start);
        Job later = job("later", "team-a", start.plusSeconds(2), Phase.queued, 0);
        Job earlier = job("earlier", "team-a", start, Phase.queued, 0);
        store.add(later);
        store.add(earlier);

        service.retryQueued();

        assertThat(earlier.phase()).isEqualTo(Phase.running);
        assertThat(earlier.allocationReplicas()).isEqualTo(1);
        assertThat(later.phase()).isEqualTo(Phase.queued);
        assertThat(store.queuePosition(later.id())).isEqualTo(1);
        assertThat(((SparkJobSpec) jobs.created.get(0)).jobId()).isEqualTo("earlier");
    }

    @Test
    void failedCreateDoesNotStartALaterQueuedJob() {
        FakeClusterView cluster = cluster(10);
        JobStore store = new JobStore();
        FailFirst jobs = new FailFirst();
        SubmissionService service = service(cluster, store, jobs, 1, start);
        Job earlier = job("earlier", "team-a", start, Phase.queued, 0);
        Job later = job("later", "team-a", start.plusSeconds(1), Phase.queued, 0);
        store.add(later);
        store.add(earlier);

        service.retryQueued();

        assertThat(earlier.phase()).isEqualTo(Phase.queued);
        assertThat(earlier.allocationReplicas()).isZero();
        assertThat(later.phase()).isEqualTo(Phase.queued);
        assertThat(jobs.created).isEmpty();
    }

    @Test
    void laterTenantIsAdmittedWhenAnEarlierTenantDoesNotFit() {
        FakeClusterView cluster = new FakeClusterView();
        cluster.namespaces.add("team-b");
        cluster.quotas.put("team-a", new TenantQuota("team-a", 1, 1_000_000));
        cluster.quotas.put("team-b", new TenantQuota("team-b", 10, 1_000_000));
        JobStore store = new JobStore();
        RecordingClusterJobClient jobs = new RecordingClusterJobClient();
        SubmissionService service = service(cluster, store, jobs, 1, start);
        store.add(job("running", "team-a", start, Phase.running, 1));
        Job blocked = job("blocked", "team-a", start.plusSeconds(1), Phase.queued, 0);
        Job open = job("open", "team-b", start.plusSeconds(2), Phase.queued, 0);
        store.add(open);
        store.add(blocked);

        service.retryQueued();

        assertThat(blocked.phase()).isEqualTo(Phase.queued);
        assertThat(open.phase()).isEqualTo(Phase.running);
        assertThat(open.requestReplicas()).isEqualTo(1);
        assertThat(((SparkJobSpec) jobs.created.get(0)).tenant()).isEqualTo("team-b");
        assertThat(store.find("running").orElseThrow().allocationReplicas()).isEqualTo(1);
        assertThat(store.find("running").orElseThrow().requestReplicas()).isEqualTo(1);
    }

    @Test
    void quotaReadFailureOnRetryLeavesTheJobQueued() {
        FakeClusterView cluster = cluster(10);
        cluster.fail = true;
        JobStore store = new JobStore();
        RecordingClusterJobClient jobs = new RecordingClusterJobClient();
        SubmissionService service = service(cluster, store, jobs, 1, start);
        Job queued = job("queued", "team-a", start, Phase.queued, 0);
        store.add(queued);

        service.retryQueued();

        assertThat(queued.phase()).isEqualTo(Phase.queued);
        assertThat(jobs.created).isEmpty();
        assertThat(store.queued()).containsExactly(queued);
    }

    private static FakeClusterView cluster(double quotaCpu) {
        FakeClusterView cluster = new FakeClusterView();
        cluster.quotas.put("team-a", new TenantQuota("team-a", quotaCpu, 1_000_000));
        return cluster;
    }

    private static SubmissionService service(
            FakeClusterView cluster,
            JobStore store,
            ClusterJobClient jobs,
            int defaultReplicas,
            Instant now) {
        MoiraiProperties properties = new MoiraiProperties();
        properties.setPodCpu(1.0);
        properties.setPodMemoryBytes(1_000L);
        properties.setDefaultReplicas(defaultReplicas);
        return new SubmissionService(
                new AdmissionService(),
                new ResourceBuilder(),
                jobs,
                cluster,
                store,
                properties,
                Clock.fixed(now, ZoneOffset.UTC));
    }

    private static Job job(String id, String tenant, Instant submitted, Phase phase, int allocation) {
        return Job.create(
                id, tenant, Engine.spark, 1, 1, 1_000, submitted, "job.sql", new byte[] {1}, 10, phase, allocation);
    }

    private static SubmitCommand command(String tenant) {
        return new SubmitCommand("spark", tenant, "1", "job.sql", new byte[] {1});
    }

    private static final class FailFirst implements ClusterJobClient {
        private int failures = 1;
        private final List<JobSpec> created = new ArrayList<>();

        @Override
        public void create(JobSpec spec) {
            if (failures > 0) {
                failures--;
                throw new UnsupportedOperationException(IncompleteClusterJobClient.MESSAGE);
            }
            created.add(spec);
        }
    }
}
