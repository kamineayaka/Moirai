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

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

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
        assertThat(editor.parallelisms).isEmpty();
    }

    @Test
    void scaleDownSkippedWhenLagNotBelowThreshold() {
        var result = adapter.applyFlink(job(50), new Decision("f", 1, Action.scaleDown, null), true);
        assertThat(result.status()).isEqualTo(ApplyStatus.skipped);
        assertThat(result.detail()).contains("consumerLag");
        assertThat(editor.parallelisms).isEmpty();
    }

    @Test
    void successSetsParallelism() {
        var result = adapter.applyFlink(job(0), new Decision("f", 3, Action.scaleUp, null), true);
        assertThat(result.status()).isEqualTo(ApplyStatus.applied);
        assertThat(result.appliedReplicas()).isEqualTo(3);
        assertThat(editor.parallelisms).containsExactly(3);
    }

    @Test
    void targetBelowOneIsFailed() {
        var result = adapter.applyFlink(job(0), new Decision("f", 0, Action.scaleDown, null), true);
        assertThat(result.status()).isEqualTo(ApplyStatus.failed);
        assertThat(editor.parallelisms).isEmpty();
    }

    @Test
    void incompleteEditorIsFailed() {
        editor.fail = true;
        var result = adapter.applyFlink(job(0), new Decision("f", 2, Action.scaleUp, null), true);
        assertThat(result.status()).isEqualTo(ApplyStatus.failed);
        assertThat(result.detail()).contains("not implemented");
        assertThat(result.appliedReplicas()).isEqualTo(4);
    }

    @Test
    void unsetScaleDownThresholdSkipsScaleDown() {
        properties.setFlinkScaleDownLagThreshold(null);
        var result = adapter.applyFlink(job(0), new Decision("f", 1, Action.scaleDown, null), true);
        assertThat(result.status()).isEqualTo(ApplyStatus.skipped);
        assertThat(editor.parallelisms).isEmpty();
    }

    private Job job(long lag) {
        Job job = Job.create("f", "team-a", Engine.flink, 1, 1, 1_000, Instant.EPOCH, "job.jar", new byte[] {1}, 10, Phase.running, 4);
        job.recordObservation(new Observation(
                "f", List.of(), 100, 0.1, false, 0, null, new FlinkObservation(false, lag, 4, true)));
        return job;
    }
}
