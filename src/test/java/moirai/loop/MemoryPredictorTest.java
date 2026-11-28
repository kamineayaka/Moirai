package moirai.loop;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class MemoryPredictorTest {

    @Test
    void predictedMemoryIsNearestRankP95TimesFactor() {
        assertThat(MemoryPredictor.nearestRankP95(List.of(10L, 20L, 30L, 40L, 100L))).isEqualTo(100);
        assertThat(MemoryPredictor.predictedBytes(List.of(10L, 20L, 30L, 40L, 100L), 1.2))
                .hasValue(120);
        assertThat(MemoryPredictor.predictedBytes(List.of(10L), 1.2)).hasValue(12);
    }

    @Test
    void emptySamplesHaveNoPrediction() {
        assertThat(MemoryPredictor.predictedBytes(List.of(), 1.2)).isEmpty();
    }
}
