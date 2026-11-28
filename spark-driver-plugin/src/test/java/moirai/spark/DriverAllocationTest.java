package moirai.spark;

import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DriverAllocationTest {

    @Test
    void pluginClassTargetsJava21() throws Exception {
        try (InputStream in = MoiraiDriverPlugin.class.getResourceAsStream("MoiraiDriverPlugin.class")) {
            byte[] bytes = in.readAllBytes();
            int major = ((bytes[6] & 0xff) << 8) | (bytes[7] & 0xff);
            assertThat(major).isEqualTo(65);
        }
        assertThat(MoiraiDriverPlugin.CLASS_NAME).isEqualTo("moirai.spark.MoiraiDriverPlugin");
    }

    @Test
    void requiredConfDisablesDynamicAllocationAndKeepsDecommissionAndShuffleTracking() {
        assertThat(SparkDriverSettings.PLUGINS).isEqualTo("spark.plugins");
        assertThat(SparkDriverSettings.requiredConf()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "spark.dynamicAllocation.enabled", "false",
                "spark.dynamicAllocation.shuffleTracking.enabled", "true",
                "spark.decommission.enabled", "true"));
    }

    @Test
    void scaleUpRequestsTheTargetTotal() {
        RecordingExecutors executors = executors("e1");
        PluginAcceptance result = plugin(executors, MapSparkConf.required()).receive(4);
        assertThat(result.applied()).isTrue();
        assertThat(result.detail()).isEqualTo("requestTotalExecutors");
        assertThat(executors.calls).containsExactly("requestTotalExecutors:4");
    }

    @Test
    void scaleUpFromNoExecutorsRequestsTheTarget() {
        RecordingExecutors executors = executors();
        PluginAcceptance result = plugin(executors, MapSparkConf.required()).receive(1);
        assertThat(result.applied()).isTrue();
        assertThat(executors.calls).containsExactly("requestTotalExecutors:1");
    }

    @Test
    void scaleDownDecommissionsLexicographicallyGreaterIds() {
        RecordingExecutors executors = executors("b", "a", "c");
        PluginAcceptance result = plugin(executors, MapSparkConf.required()).receive(1);
        assertThat(result.applied()).isTrue();
        assertThat(result.detail()).isEqualTo("decommission");
        assertThat(executors.calls).containsExactly("decommission:b,c");
    }

    @Test
    void targetAlreadyMetDoesNotCallSpark() {
        RecordingExecutors executors = executors("e1", "e2");
        PluginAcceptance result = plugin(executors, MapSparkConf.required()).receive(2);
        assertThat(result.applied()).isTrue();
        assertThat(result.detail()).isEqualTo("already at target");
        assertThat(executors.calls).isEmpty();
    }

    @Test
    void targetBelowOneIsRejected() {
        RecordingExecutors executors = executors("e1");
        PluginAcceptance result = plugin(executors, confWith("spark.dynamicAllocation.enabled", "true")).receive(0);
        assertThat(result.applied()).isFalse();
        assertThat(result.detail()).isEqualTo("target executors below 1");
        assertThat(executors.calls).isEmpty();
        assertThat(executors.idReads).isZero();
    }

    @Test
    void dynamicAllocationEnabledIsRejected() {
        RecordingExecutors executors = executors("e1");
        PluginAcceptance result = plugin(executors, confWith("spark.dynamicAllocation.enabled", "true")).receive(3);
        assertThat(result.applied()).isFalse();
        assertThat(result.detail()).contains("spark.dynamicAllocation.enabled");
        assertThat(executors.calls).isEmpty();
        assertThat(executors.idReads).isZero();
    }

    @Test
    void missingDynamicAllocationKeyStaysOff() {
        Map<String, String> values = new LinkedHashMap<>(SparkDriverSettings.requiredConf());
        values.remove(SparkDriverSettings.DYNAMIC_ALLOCATION_ENABLED);
        RecordingExecutors executors = executors("e1");
        PluginAcceptance result = plugin(executors, new MapSparkConf(values)).receive(2);
        assertThat(result.applied()).isTrue();
        assertThat(executors.calls).containsExactly("requestTotalExecutors:2");
    }

    @Test
    void decommissionDisabledIsRejected() {
        RecordingExecutors executors = executors("e1", "e2");
        PluginAcceptance result = plugin(executors, confWith("spark.decommission.enabled", "false")).receive(1);
        assertThat(result.applied()).isFalse();
        assertThat(result.detail()).contains("spark.decommission.enabled");
        assertThat(executors.calls).isEmpty();
    }

    @Test
    void shuffleTrackingDisabledIsRejected() {
        RecordingExecutors executors = executors("e1");
        PluginAcceptance result = plugin(executors, confWith("spark.dynamicAllocation.shuffleTracking.enabled", "false"))
                .receive(3);
        assertThat(result.applied()).isFalse();
        assertThat(result.detail()).contains("shuffleTracking");
        assertThat(executors.calls).isEmpty();
    }

    @Test
    void declinedRequestIsNotApplied() {
        RecordingExecutors executors = executors("e1");
        executors.declineRequest = true;
        PluginAcceptance result = plugin(executors, MapSparkConf.required()).receive(3);
        assertThat(result.applied()).isFalse();
        assertThat(result.detail()).contains("declined");
        assertThat(executors.calls).containsExactly("requestTotalExecutors:3");
    }

    @Test
    void declinedDecommissionIsNotApplied() {
        RecordingExecutors executors = executors("e1", "e2");
        executors.declineDecommission = true;
        PluginAcceptance result = plugin(executors, MapSparkConf.required()).receive(1);
        assertThat(result.applied()).isFalse();
        assertThat(executors.calls).containsExactly("decommission:e2");
    }

    @Test
    void unavailableExecutorIdsAreRejected() {
        RecordingExecutors executors = executors("e1");
        executors.ids = null;
        PluginAcceptance result = plugin(executors, MapSparkConf.required()).receive(2);
        assertThat(result.applied()).isFalse();
        assertThat(result.detail()).contains("unavailable");
        assertThat(executors.calls).isEmpty();
    }

    @Test
    void unboundAllocationThrows() {
        UnboundSparkExecutorAllocation unbound = new UnboundSparkExecutorAllocation();
        assertThatThrownBy(() -> unbound.requestTotalExecutors(2))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("blocked on cluster integration");
        assertThatThrownBy(unbound::executorIds)
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> unbound.decommission(List.of("e1")))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    private static MoiraiDriverPlugin plugin(RecordingExecutors executors, SparkConfView conf) {
        return new MoiraiDriverPlugin(executors, conf);
    }

    private static RecordingExecutors executors(String... ids) {
        RecordingExecutors executors = new RecordingExecutors();
        executors.ids = List.of(ids);
        return executors;
    }

    private static MapSparkConf confWith(String key, String value) {
        Map<String, String> values = new LinkedHashMap<>(SparkDriverSettings.requiredConf());
        values.put(key, value);
        return new MapSparkConf(values);
    }

    private static final class RecordingExecutors implements ExecutorAllocation {
        private List<String> ids = List.of();
        private boolean declineRequest;
        private boolean declineDecommission;
        private int idReads;
        private final List<String> calls = new ArrayList<>();

        @Override
        public boolean requestTotalExecutors(int targetExecutors) {
            calls.add("requestTotalExecutors:" + targetExecutors);
            return !declineRequest;
        }

        @Override
        public List<String> executorIds() {
            idReads++;
            return ids;
        }

        @Override
        public List<String> decommission(List<String> executorIds) {
            calls.add("decommission:" + String.join(",", executorIds));
            if (declineDecommission) {
                return List.of();
            }
            return List.copyOf(executorIds);
        }
    }
}
