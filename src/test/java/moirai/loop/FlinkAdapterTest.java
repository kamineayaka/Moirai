package moirai.loop;

import moirai.config.MoiraiProperties;
import moirai.model.Action;
import moirai.model.ApplyStatus;
import moirai.model.Decision;
import moirai.model.Engine;
import moirai.model.FlinkObservation;
import moirai.model.Job;
import moirai.model.Observation;
import moirai.model.Phase;
import org.junit.jupiter.api.Test;

import java.lang.reflect.RecordComponent;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FlinkAdapterTest {
    private final FakeEditor editor = new FakeEditor();
    private final MoiraiProperties properties = new MoiraiProperties();
    private final FlinkAdapter adapter;

    FlinkAdapterTest() {
        properties.setFlinkScaleDownLagThreshold(10L);
        adapter = new FlinkAdapter(editor, properties);
    }

    @Test
    void checkpointFailureIsSkipped() {
        var result = adapter.applyFlink(job(0), new Decision("f", 3, Action.scaleUp, null), false);
        assertThat(result.status()).isEqualTo(ApplyStatus.skipped);
        assertThat(result.detail()).contains("checkpointSucceeded");
        assertThat(result.appliedReplicas()).isEqualTo(4);
        assertThat(editor.changes).isEmpty();
    }

    @Test
    void actionNoneDoesNotEdit() {
        var result = adapter.applyFlink(job(0), new Decision("f", 4, Action.none, null), true);
        assertThat(result.status()).isEqualTo(ApplyStatus.skipped);
        assertThat(editor.changes).isEmpty();
    }

    @Test
    void mismatchedTaskManagersDoNotEdit() {
        var result = adapter.applyFlink(job(0, 4, 2), new Decision("f", 6, Action.scaleUp, null), true);
        assertThat(result.status()).isEqualTo(ApplyStatus.skipped);
        assertThat(result.detail()).contains("runningTaskManagers");
        assertThat(editor.changes).isEmpty();
    }

    @Test
    void scaleDownSkippedWhenLagNotBelowThreshold() {
        var result = adapter.applyFlink(job(50), new Decision("f", 1, Action.scaleDown, null), true);
        assertThat(result.status()).isEqualTo(ApplyStatus.skipped);
        assertThat(result.detail()).contains("consumerLag");
        assertThat(editor.changes).isEmpty();
    }

    @Test
    void scaleDownSkippedWhenLagEqualsThreshold() {
        var result = adapter.applyFlink(job(10), new Decision("f", 1, Action.scaleDown, null), true);
        assertThat(result.status()).isEqualTo(ApplyStatus.skipped);
        assertThat(editor.changes).isEmpty();
    }

    @Test
    void successSetsParallelism() {
        Job job = job(0);
        var result = adapter.applyFlink(job, new Decision("f", 3, Action.scaleUp, null), true);
        assertThat(result.status()).isEqualTo(ApplyStatus.applied);
        assertThat(result.appliedReplicas()).isEqualTo(3);
        assertThat(job.allocationReplicas()).isEqualTo(4);
        assertThat(editor.changes).containsExactly(new FlinkParallelismChange("team-a", "f", 3));
        assertThat(Arrays.stream(FlinkParallelismChange.class.getRecordComponents()).map(RecordComponent::getName))
                .containsExactly("namespace", "jobId", "parallelism");
    }

    @Test
    void scaleDownSetsParallelismWhenLagBelowThreshold() {
        var result = adapter.applyFlink(job(9), new Decision("f", 1, Action.scaleDown, null), true);
        assertThat(result.status()).isEqualTo(ApplyStatus.applied);
        assertThat(editor.changes).containsExactly(new FlinkParallelismChange("team-a", "f", 1));
    }

    @Test
    void targetBelowOneIsFailed() {
        var result = adapter.applyFlink(job(0), new Decision("f", 0, Action.scaleDown, null), true);
        assertThat(result.status()).isEqualTo(ApplyStatus.failed);
        assertThat(editor.changes).isEmpty();
    }

    @Test
    void incompleteEditorIsFailed() {
        editor.fail = true;
        Job job = job(0);
        var result = adapter.applyFlink(job, new Decision("f", 2, Action.scaleUp, null), true);
        assertThat(result.status()).isEqualTo(ApplyStatus.failed);
        assertThat(result.detail()).contains("blocked on cluster integration");
        assertThat(result.detail()).contains("does not delete TaskManager");
        assertThat(result.appliedReplicas()).isEqualTo(4);
        assertThat(job.allocationReplicas()).isEqualTo(4);
        assertThatThrownBy(() -> new IncompleteFlinkDeploymentEditor().applyParallelism(
                new FlinkParallelismChange("team-a", "f", 2)))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage(IncompleteFlinkDeploymentEditor.MESSAGE);
    }

    @Test
    void unsetScaleDownThresholdSkipsScaleDown() {
        properties.setFlinkScaleDownLagThreshold(null);
        var result = adapter.applyFlink(job(0), new Decision("f", 1, Action.scaleDown, null), true);
        assertThat(result.status()).isEqualTo(ApplyStatus.skipped);
        assertThat(editor.changes).isEmpty();
    }

    private Job job(long lag) {
        return job(lag, 4, 4);
    }

    private Job job(long lag, int allocation, int runningTaskManagers) {
        Job job = Job.create(
                "f", "team-a", Engine.flink, 1, 1, 1_000, Instant.EPOCH, "job.jar", new byte[] {1}, 10, Phase.running, allocation);
        job.recordObservation(new Observation(
                "f", List.of(), 100, 0.1, false, 0, null, new FlinkObservation(false, lag, runningTaskManagers, true)));
        return job;
    }
}
