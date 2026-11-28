package moirai.loop;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class FairShareTest {

    @Test
    void floorsFractionalReplicas() {
        assertThat(FairShare.replicas(1, 10, 1, 2, 5, 1)).isEqualTo(3);
    }

    @Test
    void clampsToLimit() {
        assertThat(FairShare.replicas(1, 4, 1, 1, 100, 1)).isEqualTo(4);
    }
}
