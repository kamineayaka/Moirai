package moirai.k8s;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ResourceFormulaTest {

    @Test
    void effectiveCpuUsesOvercommit() {
        assertThat(ResourceFormula.capacityCpuEffective(10, 1.5)).isEqualTo(15);
    }

    @Test
    void qCpuIsMinOfQuotaAndEffectiveCapacity() {
        assertThat(ResourceFormula.qCpu(100, 10, 1.5)).isEqualTo(15);
        assertThat(ResourceFormula.qCpu(12, 10, 1.5)).isEqualTo(12);
    }

    @Test
    void qMemoryIgnoresOvercommit() {
        assertThat(ResourceFormula.qMemory(5_000, 1_000)).isEqualTo(1_000);
        assertThat(ResourceFormula.qMemory(800, 1_000)).isEqualTo(800);
    }

    @Test
    void limitReplicasFloorsEachResourceAndTakesTheMin() {
        assertThat(ResourceFormula.limitReplicas(2.9, 2_500, 1, 1_000)).isEqualTo(2);
    }

    @Test
    void limitReplicasIsZeroWhenThePodDoesNotFit() {
        assertThat(ResourceFormula.limitReplicas(0.9, 5_000, 1, 1_000)).isZero();
    }
}
