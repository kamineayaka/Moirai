package moirai.submit;

import moirai.AdmitLab;
import moirai.model.AdmitResult;
import moirai.model.Engine;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class AdmissionServiceTest {

    @Test
    void queuesWhenLimitReplicasBelowOne() {
        AdmitLab lab = new AdmitLab();
        lab.quotaCpu = 0.5;
        AdmitResult result = lab.admit();
        assertThat(result.accepted()).isFalse();
        assertThat(result.limitReplicas()).isZero();
        assertThat(result.queuePosition()).isEqualTo(1);
        assertThat(result.initialReplicas()).isNull();
    }

    @Test
    void queuesWhenTenantRequestWouldExceedQ() {
        AdmitLab lab = new AdmitLab();
        lab.quotaCpu = 2;
        lab.running("a", "team-a", 1, 1_000);
        lab.running("b", "team-a", 1, 1_000);
        assertThat(lab.admit().accepted()).isFalse();
    }

    @Test
    void acceptsWhenTenantRequestEqualsQ() {
        AdmitLab lab = new AdmitLab();
        lab.quotaCpu = 2;
        lab.running("a", "team-a", 1, 1_000);
        assertThat(lab.admit().accepted()).isTrue();
    }

    @Test
    void queuesWhenRequestExceedsQEvenIfQuotaRemains() {
        AdmitLab lab = new AdmitLab();
        lab.quotaCpu = 100;
        lab.capacityCpu = 10;
        lab.running("a", "team-a", 1, 1_000);
        lab.running("b", "team-a", 1, 1_000);
        for (int i = 0; i < 13; i++) {
            lab.running("extra-" + i, "team-a", 1, 1_000);
        }
        assertThat(lab.admit().accepted()).isFalse();
    }

    @Test
    void queuesWhenClusterCpuExceedsEffectiveCapacity() {
        AdmitLab lab = new AdmitLab();
        lab.quotaCpu = 100;
        lab.capacityCpu = 10;
        for (int i = 0; i < 15; i++) {
            lab.running("other-" + i, "team-b", 1, 1_000);
        }
        assertThat(lab.admit().accepted()).isFalse();
    }

    @Test
    void acceptsWhenClusterCpuEqualsEffectiveCapacity() {
        AdmitLab lab = new AdmitLab();
        lab.quotaCpu = 100;
        lab.capacityCpu = 10;
        for (int i = 0; i < 14; i++) {
            lab.running("other-" + i, "team-b", 1, 1_000);
        }
        assertThat(lab.admit().accepted()).isTrue();
    }

    @Test
    void queuesWhenOtherTenantsFillClusterMemory() {
        AdmitLab lab = new AdmitLab();
        lab.capacityMemory = 10_000;
        lab.quotaMemory = 1_000_000;
        lab.podMemory = 1_000;
        lab.running("other", "team-b", 1, 9_500);
        assertThat(lab.admit().accepted()).isFalse();
    }

    @Test
    void acceptsWhenClusterMemoryEqualsCapacity() {
        AdmitLab lab = new AdmitLab();
        lab.capacityMemory = 10_000;
        lab.quotaMemory = 1_000_000;
        lab.podMemory = 1_000;
        lab.running("other", "team-b", 1, 9_000);
        assertThat(lab.admit().accepted()).isTrue();
    }

    @Test
    void queuesWhenOnePodDoesNotFit() {
        AdmitLab lab = new AdmitLab();
        lab.requestFits = false;
        AdmitResult result = lab.admit();
        assertThat(result.accepted()).isFalse();
        assertThat(result.initialReplicas()).isNull();
        assertThat(result.limitReplicas()).isGreaterThanOrEqualTo(1);
    }

    @Test
    void initialReplicasIsOneWhenDefaultScaleDoesNotFit() {
        AdmitLab lab = new AdmitLab();
        lab.defaultFits = false;
        lab.defaultReplicas = 8;
        AdmitResult result = lab.admit();
        assertThat(result.accepted()).isTrue();
        assertThat(result.initialReplicas()).isEqualTo(1);
    }

    @Test
    void initialReplicasIsMinOfDefaultFairShareAndLimit() {
        AdmitLab lab = new AdmitLab();
        lab.defaultReplicas = 2;
        AdmitResult result = lab.admit();
        assertThat(result.accepted()).isTrue();
        assertThat(result.initialReplicas()).isEqualTo(2);
        assertThat(result.initialReplicas()).isLessThanOrEqualTo(result.limitReplicas());
    }

    @Test
    void idlePeerDoesNotConsumeFairShare() {
        AdmitLab lab = new AdmitLab();
        lab.quotaCpu = 10;
        lab.defaultReplicas = 100;
        lab.running("peer", "team-a", 1, 1_000);
        AdmitResult result = lab.admit();
        assertThat(result.accepted()).isTrue();
        assertThat(result.limitReplicas()).isEqualTo(10);
        assertThat(result.initialReplicas()).isEqualTo(9);
    }

    @Test
    void initialReplicasIsFairShareWhenPeersShareTheRemainder() {
        AdmitLab lab = new AdmitLab();
        lab.quotaCpu = 5;
        lab.defaultReplicas = 100;
        lab.demanding("peer", "team-a", 1);
        AdmitResult result = lab.admit();
        assertThat(result.accepted()).isTrue();
        assertThat(result.limitReplicas()).isEqualTo(5);
        assertThat(result.initialReplicas()).isEqualTo(2);
    }

    @Test
    void initialReplicasUsesTheTighterMemoryFairShare() {
        AdmitLab lab = new AdmitLab();
        lab.quotaCpu = 100;
        lab.quotaMemory = 5_000;
        lab.defaultReplicas = 100;
        lab.running("peer", "team-a", 1, 1_000);
        AdmitResult result = lab.admit();
        assertThat(result.accepted()).isTrue();
        assertThat(result.limitReplicas()).isEqualTo(5);
        assertThat(result.initialReplicas()).isEqualTo(4);
    }

    @Test
    void initialReplicasIsLimitWhenDefaultScaleIsHigher() {
        AdmitLab lab = new AdmitLab();
        lab.quotaCpu = 3;
        lab.defaultReplicas = 100;
        AdmitResult result = lab.admit();
        assertThat(result.accepted()).isTrue();
        assertThat(result.initialReplicas()).isEqualTo(3);
        assertThat(result.initialReplicas()).isEqualTo(result.limitReplicas());
    }

    @Test
    void doesNotLowerAnotherJobWhenItsAllocationExceedsFairShare() {
        AdmitLab lab = new AdmitLab();
        lab.quotaCpu = 2;
        lab.defaultReplicas = 8;
        lab.running.add(new RunningShare("peer", "team-a", Engine.spark, 1, 1, 1_000, 1, 8));
        AdmitResult result = lab.admit();
        assertThat(result.accepted()).isTrue();
        assertThat(result.initialReplicas()).isEqualTo(1);
        assertThat(lab.running.get(0).requestReplicas()).isEqualTo(1);
        assertThat(lab.running.get(0).allocationReplicas()).isEqualTo(8);
    }

    @Test
    void doesNotChangeOtherJobs() {
        AdmitLab lab = new AdmitLab();
        lab.running("peer", "team-a", 1, 1_000);
        lab.admit();
        assertThat(lab.running.get(0).requestReplicas()).isEqualTo(1);
    }

    @Test
    void queuedWorkIsNotInTheRequestSum() {
        AdmitLab lab = new AdmitLab();
        lab.quotaCpu = 2;
        lab.running("already", "team-a", 1, 1_000);
        assertThat(lab.admit().accepted()).isTrue();
    }
}
