package moirai.loop;

import moirai.config.MoiraiProperties;
import moirai.k8s.FakeClusterView;
import moirai.k8s.IncompleteClusterView;
import moirai.model.Engine;
import moirai.model.FlinkObservation;
import moirai.model.Job;
import moirai.model.Observation;
import moirai.model.Phase;
import moirai.model.Sample;
import moirai.model.SparkObservation;
import moirai.model.TenantQuota;
import moirai.spark.MapSparkConf;
import moirai.spark.MoiraiDriverPlugin;
import moirai.spark.SparkConfView;
import moirai.spark.SparkDriverSettings;
import moirai.submit.AdmissionService;
import moirai.submit.JobStore;
import moirai.submit.RecordingClusterJobClient;
import moirai.submit.ResourceBuilder;
import moirai.submit.SubmissionService;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class AllocationSchedulerTest {
    private final Instant start = Instant.parse("2026-11-28T00:00:00Z");

    @Test
    void passesThreeSecondTimeout() {
        Harness harness = new Harness(start);
        Job job = running(harness, "s", 1, start);
        harness.metrics.byId.put("s", sparkObservation("s", 0, 100, 0.1));
        harness.scheduler.tick();
        assertThat(harness.metrics.timeouts).containsExactly(Duration.ofSeconds(3));
        assertThat(job.allocationReplicas()).isEqualTo(1);
    }

    @Test
    void metricFailureDoesNotAppendSampleOrChangeAllocation() {
        Harness harness = new Harness(start);
        Job job = running(harness, "s", 4, start);
        job.addSample(new Sample(start.minus(Duration.ofMinutes(1)), 100, 0.1));
        harness.metrics.failure = new RuntimeException("timeout");
        harness.scheduler.tick();
        assertThat(job.samples()).hasSize(1);
        assertThat(job.allocationReplicas()).isEqualTo(4);
        assertThat(harness.driver.calls).isEmpty();
    }

    @Test
    void skipsTickWhenPreviousRoundStillRunning() throws Exception {
        Harness harness = new Harness(start);
        running(harness, "s", 1, start);
        harness.metrics.byId.put("s", sparkObservation("s", 0, 100, 0.1));
        CountDownLatch inside = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        harness.metrics.onCollect = () -> {
            inside.countDown();
            try {
                assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(ex);
            }
        };
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread thread = new Thread(() -> {
            try {
                harness.scheduler.tick();
            } catch (Throwable ex) {
                failure.set(ex);
            }
        });
        thread.start();
        assertThat(inside.await(5, TimeUnit.SECONDS)).isTrue();
        harness.scheduler.tick();
        assertThat(harness.metrics.ids).containsExactly("s");
        release.countDown();
        thread.join(5_000);
        assertThat(failure.get()).isNull();
    }

    @Test
    void quotaReadFailureDoesNotScaleThatTenant() {
        Harness harness = new Harness(start);
        harness.cluster.namespaces.add("team-b");
        harness.cluster.quotas.put("team-b", new TenantQuota("team-b", 10, 1_000_000));
        harness.cluster.failingTenants.add("team-a");
        Job blocked = running(harness, "blocked", 4, start);
        Job other = Job.create("other", "team-b", Engine.spark, 1, 1, 1_000, start, "q.sql", new byte[] {1}, 10, Phase.running, 4);
        harness.store.add(other);
        harness.metrics.byId.put("other", sparkObservation("other", 0, 100, 0.1));
        harness.scheduler.tick();
        assertThat(blocked.allocationReplicas()).isEqualTo(4);
        assertThat(other.allocationReplicas()).isEqualTo(1);
        assertThat(harness.metrics.ids).containsExactly("other");
    }

    @Test
    void skippedApplyDoesNotChangeAllocation() {
        Harness harness = new Harness(start);
        Job job = running(harness, "s", 4, start);
        harness.driver.reachable = false;
        harness.metrics.byId.put("s", sparkObservation("s", 0, 100, 0.1));
        harness.scheduler.tick();
        assertThat(job.allocationReplicas()).isEqualTo(4);
    }

    @Test
    void failedApplyDoesNotChangeAllocation() {
        Harness harness = new Harness(start);
        Job job = running(harness, "s", 4, start);
        harness.driver.throwOnDecommission = true;
        harness.metrics.byId.put("s", sparkObservation("s", 0, 100, 0.1));
        harness.scheduler.tick();
        assertThat(job.allocationReplicas()).isEqualTo(4);
    }

    @Test
    void appliedUpdatesAllocation() {
        Harness harness = new Harness(start);
        Job job = running(harness, "s", 4, start);
        harness.metrics.byId.put("s", sparkObservation("s", 0, 100, 0.1));
        harness.scheduler.tick();
        assertThat(job.allocationReplicas()).isEqualTo(1);
        assertThat(job.lastAllocationChangeAt()).isEqualTo(start);
        assertThat(harness.driver.calls).containsExactly("down:1");
    }

    @Test
    void appliedPluginScaleUpUpdatesAllocation() {
        RecordingAllocation executors = new RecordingAllocation();
        executors.ids = List.of("executor-1");
        Harness harness = new Harness(start, pluginDriver(executors, MapSparkConf.required()));
        Job job = running(harness, "s", 1, start);
        job.addSample(new Sample(start.minus(Duration.ofMinutes(2)), 100, 0.1));
        job.addSample(new Sample(start.minus(Duration.ofMinutes(1)), 100, 0.1));
        harness.metrics.byId.put("s", sparkObservation("s", 4, 100, 0.1));
        harness.scheduler.tick();
        assertThat(job.allocationReplicas()).isEqualTo(10);
        assertThat(job.lastAllocationChangeAt()).isEqualTo(start);
        assertThat(executors.calls).containsExactly("requestTotalExecutors:10");
    }

    @Test
    void appliedPluginScaleDownDecommissionsExcess() {
        RecordingAllocation executors = new RecordingAllocation();
        executors.ids = List.of("e1", "e2", "e3", "e4");
        Harness harness = new Harness(start, pluginDriver(executors, MapSparkConf.required()));
        Job job = running(harness, "s", 4, start);
        harness.metrics.byId.put("s", sparkObservation("s", 0, 100, 0.1));
        harness.scheduler.tick();
        assertThat(job.allocationReplicas()).isEqualTo(1);
        assertThat(job.lastAllocationChangeAt()).isEqualTo(start);
        assertThat(executors.calls).containsExactly("decommission:e2,e3,e4");
    }

    @Test
    void pluginRejectionDoesNotChangeAllocation() {
        RecordingAllocation executors = new RecordingAllocation();
        executors.ids = List.of("executor-1");
        Map<String, String> conf = new LinkedHashMap<>(SparkDriverSettings.requiredConf());
        conf.put(SparkDriverSettings.DYNAMIC_ALLOCATION_ENABLED, "true");
        Harness harness = new Harness(start, pluginDriver(executors, new MapSparkConf(conf)));
        Job job = running(harness, "s", 1, start);
        job.addSample(new Sample(start.minus(Duration.ofMinutes(2)), 100, 0.1));
        job.addSample(new Sample(start.minus(Duration.ofMinutes(1)), 100, 0.1));
        harness.metrics.byId.put("s", sparkObservation("s", 4, 100, 0.1));
        harness.scheduler.tick();
        assertThat(job.allocationReplicas()).isEqualTo(1);
        assertThat(job.lastAllocationChangeAt()).isNull();
        assertThat(executors.calls).isEmpty();
    }

    @Test
    void retriesQueuedAdmissionInSubmissionOrder() {
        Harness harness = new Harness(start);
        harness.cluster.quotas.put("team-a", new TenantQuota("team-a", 2, 1_000_000));
        Job running = running(harness, "running", 1, start);
        Job first = queued(harness, "first", start);
        Job second = queued(harness, "second", start.plusSeconds(1));
        harness.metrics.failure = new RuntimeException("no scale");
        harness.scheduler.tick();
        assertThat(first.phase()).isEqualTo(Phase.running);
        assertThat(first.allocationReplicas()).isEqualTo(1);
        assertThat(second.phase()).isEqualTo(Phase.queued);
        assertThat(harness.store.queuePosition(second.id())).isEqualTo(1);
        assertThat(running.requestReplicas()).isEqualTo(1);
        assertThat(first.requestReplicas()).isEqualTo(1);
        assertThat(harness.jobs.created).hasSize(1);
    }

    @Test
    void newlyAdmittedJobIsNotScaledInTheSameTick() {
        Harness harness = new Harness(start);
        harness.cluster.quotas.put("team-a", new TenantQuota("team-a", 4, 1_000_000));
        running(harness, "running", 1, start);
        Job queued = queued(harness, "fresh", start);
        harness.metrics.byId.put("running", sparkObservation("running", 0, 100, 0.1));
        harness.metrics.byId.put("fresh", sparkObservation("fresh", 20, 100, 0.1));
        harness.scheduler.tick();
        assertThat(queued.phase()).isEqualTo(Phase.running);
        assertThat(queued.allocationReplicas()).isEqualTo(1);
        assertThat(harness.metrics.ids).containsExactly("running");
    }

    @Test
    void tickSurvivesIncompleteClusterView() {
        MoiraiProperties properties = configured();
        JobStore store = new JobStore();
        Job job = Job.create("s", "team-a", Engine.spark, 1, 1, 1_000, start, "q.sql", new byte[] {1}, 4, Phase.running, 2);
        store.add(job);
        AllocationScheduler scheduler = new AllocationScheduler(
                new SubmissionService(
                        new AdmissionService(),
                        new ResourceBuilder(),
                        new RecordingClusterJobClient(),
                        new IncompleteClusterView(),
                        store,
                        properties,
                        Clock.fixed(start, ZoneOffset.UTC)),
                store,
                new IncompleteClusterView(),
                new ScriptedMetrics(),
                new AllocationPolicy(),
                new SparkAdapter(new FakeDriver(), properties, Clock.fixed(start, ZoneOffset.UTC)),
                new FlinkAdapter(new FakeEditor(), properties),
                properties,
                Clock.fixed(start, ZoneOffset.UTC));
        scheduler.tick();
        assertThat(job.allocationReplicas()).isEqualTo(2);
    }

    @Test
    void checkpointSuccessAppliesParallelism() {
        Harness harness = new Harness(start);
        Job job = flinkRunning(harness, "f", 1);
        job.addSample(new Sample(start.minus(Duration.ofMinutes(2)), 100, 0.1));
        job.addSample(new Sample(start.minus(Duration.ofMinutes(1)), 100, 0.1));
        harness.metrics.byId.put("f", flinkObservation("f", true, 0, 1, true, 100, 0.1));
        harness.scheduler.tick();
        assertThat(job.allocationReplicas()).isEqualTo(10);
        assertThat(job.lastAllocationChangeAt()).isEqualTo(start);
        assertThat(harness.editor.changes).containsExactly(new FlinkParallelismChange("team-a", "f", 10));
    }

    @Test
    void checkpointFailureDoesNotChangeParallelism() {
        Harness harness = new Harness(start);
        Job job = flinkRunning(harness, "f", 1);
        job.addSample(new Sample(start.minus(Duration.ofMinutes(2)), 100, 0.1));
        job.addSample(new Sample(start.minus(Duration.ofMinutes(1)), 100, 0.1));
        harness.metrics.byId.put("f", flinkObservation("f", true, 0, 1, false, 100, 0.1));
        harness.scheduler.tick();
        assertThat(job.allocationReplicas()).isEqualTo(1);
        assertThat(job.lastAllocationChangeAt()).isNull();
        assertThat(harness.editor.changes).isEmpty();
    }

    @Test
    void lagBelowThresholdAppliesLowerParallelism() {
        Harness harness = new Harness(start);
        Job job = flinkRunning(harness, "f", 4);
        harness.metrics.byId.put("f", flinkObservation("f", false, 0, 4, true, 100, 0.1));
        harness.scheduler.tick();
        assertThat(job.allocationReplicas()).isEqualTo(1);
        assertThat(harness.editor.changes).containsExactly(new FlinkParallelismChange("team-a", "f", 1));
    }

    @Test
    void lagAboveScaleDownThresholdDoesNotApply() {
        Harness harness = new Harness(start);
        Job job = flinkRunning(harness, "f", 4);
        harness.metrics.byId.put("f", flinkObservation("f", false, 50, 4, true, 100, 0.1));
        harness.scheduler.tick();
        assertThat(job.allocationReplicas()).isEqualTo(4);
        assertThat(harness.editor.changes).isEmpty();
    }

    @Test
    void lowCpuDoesNotApplyFlinkScaleDown() {
        Harness harness = new Harness(start);
        Job job = flinkRunning(harness, "f", 4);
        harness.metrics.byId.put("f", flinkObservation("f", false, 0, 4, true, 3_500, 0.1));
        harness.scheduler.tick();
        assertThat(job.allocationReplicas()).isEqualTo(4);
        assertThat(harness.editor.changes).isEmpty();
    }

    @Test
    void runningTaskManagersMismatchDoesNotApply() {
        Harness harness = new Harness(start);
        Job job = flinkRunning(harness, "f", 4);
        harness.metrics.byId.put("f", flinkObservation("f", true, 0, 2, true, 100, 0.1));
        harness.scheduler.tick();
        assertThat(job.allocationReplicas()).isEqualTo(4);
        assertThat(harness.editor.changes).isEmpty();
    }

    @Test
    void incompleteFlinkEditorDoesNotChangeAllocation() {
        Harness harness = new Harness(start);
        harness.editor.fail = true;
        Job job = flinkRunning(harness, "f", 4);
        harness.metrics.byId.put("f", flinkObservation("f", false, 0, 4, true, 100, 0.1));
        harness.scheduler.tick();
        assertThat(job.allocationReplicas()).isEqualTo(4);
        assertThat(job.lastAllocationChangeAt()).isNull();
        assertThat(harness.editor.changes).isEmpty();
    }

    @Test
    void flinkLimitShrinkWithoutCheckpointDoesNotEdit() {
        Harness harness = new Harness(start);
        harness.cluster.quotas.put("team-a", new TenantQuota("team-a", 2, 1_000_000));
        Job job = flinkRunning(harness, "f", 5);
        harness.metrics.byId.put("f", flinkObservation("f", false, 0, 5, false, 100, 0.1));
        harness.scheduler.tick();
        assertThat(job.limitReplicas()).isEqualTo(2);
        assertThat(job.allocationReplicas()).isEqualTo(5);
        assertThat(harness.editor.changes).isEmpty();
    }

    @Test
    void flinkLimitShrinkAppliesParallelismAfterCheckpoint() {
        Harness harness = new Harness(start);
        harness.cluster.quotas.put("team-a", new TenantQuota("team-a", 2, 1_000_000));
        Job job = flinkRunning(harness, "f", 5);
        harness.metrics.byId.put("f", flinkObservation("f", false, 0, 5, true, 100, 0.1));
        harness.scheduler.tick();
        assertThat(job.allocationReplicas()).isEqualTo(2);
        assertThat(harness.editor.changes).containsExactly(new FlinkParallelismChange("team-a", "f", 2));
    }

    @Test
    void flinkLimitShrinkWithoutObservationDoesNotEdit() {
        Harness harness = new Harness(start);
        harness.cluster.quotas.put("team-a", new TenantQuota("team-a", 2, 1_000_000));
        Job job = flinkRunning(harness, "f", 5);
        harness.metrics.failure = new RuntimeException("timeout");
        harness.scheduler.tick();
        assertThat(job.limitReplicas()).isEqualTo(2);
        assertThat(job.allocationReplicas()).isEqualTo(5);
        assertThat(harness.editor.changes).isEmpty();
    }

    @Test
    void succeededJobIsNotScaled() {
        Harness harness = new Harness(start);
        Job done = Job.create("done", "team-a", Engine.spark, 1, 1, 1_000, start, "q.sql", new byte[] {1}, 4, Phase.succeeded, 3);
        harness.store.add(done);
        harness.scheduler.tick();
        assertThat(harness.metrics.ids).isEmpty();
        assertThat(done.allocationReplicas()).isEqualTo(3);
    }

    private static Observation sparkObservation(String id, long pending, long memory, double cpu) {
        return new Observation(id, List.of(), memory, cpu, false, 0, new SparkObservation(pending, 1), null);
    }

    private static Observation flinkObservation(
            String id,
            boolean backpressure,
            long lag,
            int runningTaskManagers,
            boolean checkpoint,
            long memory,
            double cpu) {
        return new Observation(
                id,
                List.of(),
                memory,
                cpu,
                false,
                0,
                null,
                new FlinkObservation(backpressure, lag, runningTaskManagers, checkpoint));
    }

    private Job flinkRunning(Harness harness, String id, int allocation) {
        Job job = Job.create(
                id, "team-a", Engine.flink, 1, 1, 1_000, start, "job.jar", new byte[] {1}, 10, Phase.running, allocation);
        harness.store.add(job);
        return job;
    }

    private static Job running(Harness harness, String id, int allocation, Instant submitted) {
        Job job = Job.create(id, "team-a", Engine.spark, 1, 1, 1_000, submitted, "q.sql", new byte[] {1}, 10, Phase.running, allocation);
        harness.store.add(job);
        return job;
    }

    private static Job queued(Harness harness, String id, Instant submitted) {
        Job job = Job.create(id, "team-a", Engine.spark, 1, 1, 1_000, submitted, "q.sql", new byte[] {1}, 10, Phase.queued, 0);
        harness.store.add(job);
        return job;
    }

    private static PluginBackedDriver pluginDriver(RecordingAllocation executors, SparkConfView conf) {
        return new PluginBackedDriver(new MoiraiDriverPlugin(executors, conf));
    }

    private static MoiraiProperties configured() {
        MoiraiProperties properties = new MoiraiProperties();
        properties.setPodCpu(1.0);
        properties.setPodMemoryBytes(1_000L);
        properties.setDefaultReplicas(1);
        properties.setFlinkLagThreshold(100L);
        properties.setFlinkScaleDownLagThreshold(10L);
        return properties;
    }

    private static final class Harness {
        final FakeClusterView cluster = new FakeClusterView();
        final ScriptedMetrics metrics = new ScriptedMetrics();
        final FakeDriver driver = new FakeDriver();
        final FakeEditor editor = new FakeEditor();
        final JobStore store = new JobStore();
        final RecordingClusterJobClient jobs = new RecordingClusterJobClient();
        final AllocationScheduler scheduler;

        Harness(Instant now) {
            this(now, null);
        }

        Harness(Instant now, SparkDriverGateway gateway) {
            MoiraiProperties properties = configured();
            Clock clock = Clock.fixed(now, ZoneOffset.UTC);
            SubmissionService submissions = new SubmissionService(
                    new AdmissionService(), new ResourceBuilder(), jobs, cluster, store, properties, clock);
            scheduler = new AllocationScheduler(
                    submissions,
                    store,
                    cluster,
                    metrics,
                    new AllocationPolicy(),
                    new SparkAdapter(gateway == null ? driver : gateway, properties, clock),
                    new FlinkAdapter(editor, properties),
                    properties,
                    clock);
        }
    }
}
