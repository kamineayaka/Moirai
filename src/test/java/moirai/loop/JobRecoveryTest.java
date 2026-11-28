package moirai.loop;

import moirai.config.MoiraiProperties;
import moirai.k8s.FakeClusterView;
import moirai.k8s.IncompleteClusterView;
import moirai.model.Engine;
import moirai.model.Job;
import moirai.model.ManagedWorkload;
import moirai.model.Phase;
import moirai.model.SparkObservation;
import moirai.model.TenantQuota;
import moirai.submit.JobStore;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class JobRecoveryTest {

    @Test
    void restoresAllocationAndRebuildsQueueOrder() {
        FakeClusterView cluster = new FakeClusterView();
        cluster.quotas.put("team-a", new TenantQuota("team-a", 8, 8_000));
        Instant first = Instant.parse("2026-11-28T00:00:00Z");
        Instant second = first.plusSeconds(5);
        Instant third = first.plusSeconds(9);
        cluster.workloads = List.of(
                workload("later", Phase.queued, 0, third),
                workload("running", Phase.running, 3, second),
                workload("earlier", Phase.queued, 0, first));
        JobStore store = new JobStore();
        MoiraiProperties properties = new MoiraiProperties();
        new JobRecovery(cluster, store, properties).restore();

        Job running = store.find("running").orElseThrow();
        assertThat(running.allocationReplicas()).isEqualTo(3);
        assertThat(running.requestReplicas()).isEqualTo(1);
        assertThat(running.samples()).isEmpty();
        assertThat(running.phase()).isEqualTo(Phase.running);
        assertThat(store.queuePosition("earlier")).isEqualTo(1);
        assertThat(store.queuePosition("later")).isEqualTo(2);
        assertThat(running.limitReplicas()).isEqualTo(8);
    }

    @Test
    void restoredJobsDoNotScaleUpWithoutSamples() {
        FakeClusterView cluster = new FakeClusterView();
        Instant at = Instant.parse("2026-11-28T00:00:00Z");
        cluster.workloads = List.of(workload("running", Phase.running, 1, at));
        JobStore store = new JobStore();
        MoiraiProperties properties = new MoiraiProperties();
        properties.setFlinkLagThreshold(100L);
        properties.setFlinkScaleDownLagThreshold(10L);
        new JobRecovery(cluster, store, properties).restore();
        Job job = store.find("running").orElseThrow();
        PolicyLabView view = new PolicyLabView();
        var decision = view.request(job, new SparkObservation(8, 1)).get(0);
        assertThat(decision.action()).isEqualTo(moirai.model.Action.none);
        assertThat(job.samples()).isEmpty();
    }

    @Test
    void restoredFlinkAllocationIsDeploymentParallelism() {
        FakeClusterView cluster = new FakeClusterView();
        Instant at = Instant.parse("2026-11-28T00:00:00Z");
        cluster.workloads = List.of(new ManagedWorkload(
                "stream", "team-a", Engine.flink, 1, 1, 1_000, 4, 1, Phase.running, at));
        JobStore store = new JobStore();
        new JobRecovery(cluster, store, new MoiraiProperties()).restore();
        Job job = store.find("stream").orElseThrow();
        assertThat(job.engine()).isEqualTo(Engine.flink);
        assertThat(job.allocationReplicas()).isEqualTo(4);
        assertThat(job.samples()).isEmpty();
    }

    @Test
    void incompleteViewLeavesStoreEmpty() {
        JobStore store = new JobStore();
        new JobRecovery(new IncompleteClusterView(), store, new MoiraiProperties()).restore();
        assertThat(store.isEmpty()).isTrue();
    }

    private static ManagedWorkload workload(String id, Phase phase, int replicas, Instant at) {
        return new ManagedWorkload(id, "team-a", Engine.spark, 2, 1, 1_000, replicas, 1, phase, at);
    }

    private static final class PolicyLabView {
        java.util.List<moirai.model.Decision> request(Job job, SparkObservation spark) {
            moirai.loop.PolicyJob snapshot = moirai.loop.PolicyJob.from(job);
            var observation = new moirai.model.Observation(
                    job.id(), List.of(), 100, 0.1, false, 100, spark, null);
            var settings = new MoiraiProperties().policySettings().withThresholds(100L, 10L);
            return new AllocationPolicy().decide(new moirai.loop.PolicyRequest(
                    List.of(snapshot),
                    java.util.Map.of(job.id(), observation),
                    java.util.Map.of("team-a", new TenantQuota("team-a", 10, 1_000_000)),
                    new moirai.model.ClusterCapacity(100, 10_000_000),
                    settings,
                    Instant.parse("2026-11-28T01:00:00Z"),
                    false,
                    100));
        }
    }
}
