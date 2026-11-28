package moirai.submit;

import moirai.model.Engine;
import moirai.model.Job;
import moirai.model.Phase;
import moirai.spark.MoiraiDriverPlugin;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class ResourceBuilderTest {

    @Test
    void sparkSpecFixesPodSizeAndDisablesDynamicAllocation() {
        Job job = sample(Engine.spark, "query.sql", "select 1".getBytes());
        SparkJobSpec spec = (SparkJobSpec) new ResourceBuilder().build(job, 3);
        assertThat(spec.executorInstances()).isEqualTo(3);
        assertThat(spec.requestCpu()).isEqualTo(spec.limitCpu()).isEqualTo(1);
        assertThat(spec.requestMemory()).isEqualTo(spec.limitMemory()).isEqualTo(1_000);
        assertThat(spec.dynamicAllocationEnabled()).isFalse();
        assertThat(spec.decommissionEnabled()).isTrue();
        assertThat(spec.shuffleTrackingEnabled()).isTrue();
        assertThat(spec.driverPluginRequested()).isTrue();
        assertThat(spec.driverPluginClass()).isEqualTo(MoiraiDriverPlugin.CLASS_NAME);
        assertThat(spec.driverPluginClass()).isEqualTo("moirai.spark.MoiraiDriverPlugin");
        assertThat(spec.image()).isEqualTo(SparkApplicationImage.NAME);
        assertThat(spec.image()).isEqualTo("apache/spark:4.3.0");
        assertThat(spec.script()).isEqualTo("select 1".getBytes());
        assertThat(spec.weightAnnotation()).isEqualTo("allocation.weight");
        assertThat(spec.weight()).isEqualTo(2);
    }

    @Test
    void flinkSpecSetsParallelismAndMatchingPodSize() {
        Job job = sample(Engine.flink, "job.jar", new byte[] {1, 2, 3});
        FlinkJobSpec spec = (FlinkJobSpec) new ResourceBuilder().build(job, 4);
        assertThat(spec.parallelism()).isEqualTo(4);
        assertThat(spec.requestCpu()).isEqualTo(spec.limitCpu()).isEqualTo(1);
        assertThat(spec.requestMemory()).isEqualTo(spec.limitMemory()).isEqualTo(1_000);
        assertThat(spec.artifact()).containsExactly(1, 2, 3);
        assertThat(spec.weightAnnotation()).isEqualTo("allocation.weight");
        assertThat(spec.weight()).isEqualTo(2);
    }

    @Test
    void weightAnnotationName() {
        assertThat(AllocationAnnotations.WEIGHT).isEqualTo("allocation.weight");
    }

    private static Job sample(Engine engine, String name, byte[] body) {
        return Job.create("job-1", "team-a", engine, 2, 1, 1_000, Instant.EPOCH, name, body, 8, Phase.running, 1);
    }
}
