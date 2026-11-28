package moirai.loop;

import moirai.config.MoiraiProperties;
import moirai.model.Action;
import moirai.model.ApplyStatus;
import moirai.model.Decision;
import moirai.model.Engine;
import moirai.model.Job;
import moirai.model.Phase;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SparkAdapterTest {
    private final Instant now = Instant.parse("2026-11-28T00:00:00Z");
    private final FakeDriver driver = new FakeDriver();
    private final SparkAdapter adapter = new SparkAdapter(
            driver, new MoiraiProperties(), Clock.fixed(now, ZoneOffset.UTC));

    @Test
    void scaleUpCallsRequestTotalExecutors() {
        var result = adapter.applySpark(job(null), new Decision("s", 3, Action.scaleUp, null));
        assertThat(result.status()).isEqualTo(ApplyStatus.applied);
        assertThat(result.appliedReplicas()).isEqualTo(3);
        assertThat(driver.calls).containsExactly("up:3");
    }

    @Test
    void scaleDownDecommissionsExcess() {
        var result = adapter.applySpark(job(null), new Decision("s", 1, Action.scaleDown, null));
        assertThat(result.status()).isEqualTo(ApplyStatus.applied);
        assertThat(driver.calls).containsExactly("down:1");
    }

    @Test
    void unreachableDriverIsSkipped() {
        driver.reachable = false;
        var result = adapter.applySpark(job(null), new Decision("s", 3, Action.scaleUp, null));
        assertThat(result.status()).isEqualTo(ApplyStatus.skipped);
        assertThat(result.detail()).contains("unreachable");
        assertThat(driver.calls).isEmpty();
    }

    @Test
    void cooldownIsSkipped() {
        var result = adapter.applySpark(
                job(now.minus(Duration.ofSeconds(10))), new Decision("s", 3, Action.scaleUp, null));
        assertThat(result.status()).isEqualTo(ApplyStatus.skipped);
        assertThat(result.detail()).contains("cooldown");
        assertThat(driver.calls).isEmpty();
    }

    @Test
    void targetBelowOneIsFailed() {
        var result = adapter.applySpark(job(null), new Decision("s", 0, Action.scaleDown, null));
        assertThat(result.status()).isEqualTo(ApplyStatus.failed);
        assertThat(driver.calls).isEmpty();
    }

    @Test
    void incompleteGatewayMethodsThrow() {
        IncompleteSparkDriverGateway gateway = new IncompleteSparkDriverGateway();
        Job job = job(null);
        assertThatThrownBy(() -> gateway.reachable(job))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("blocked on cluster integration");
        assertThatThrownBy(() -> gateway.requestTotalExecutors(job, 2))
                .isInstanceOf(UnsupportedOperationException.class);
        driver.throwOnReachable = true;
        var result = adapter.applySpark(job, new Decision("s", 2, Action.scaleUp, null));
        assertThat(result.status()).isEqualTo(ApplyStatus.failed);
        assertThat(result.appliedReplicas()).isEqualTo(job.allocationReplicas());
    }

    @Test
    void applyDoesNotWriteAllocation() {
        Job job = job(null);
        int before = job.allocationReplicas();
        var applied = adapter.applySpark(job, new Decision("s", 3, Action.scaleUp, null));
        assertThat(applied.status()).isEqualTo(ApplyStatus.applied);
        assertThat(applied.appliedReplicas()).isEqualTo(3);
        assertThat(job.allocationReplicas()).isEqualTo(before);
        driver.reachable = false;
        var skipped = adapter.applySpark(job, new Decision("s", 5, Action.scaleUp, null));
        assertThat(skipped.status()).isEqualTo(ApplyStatus.skipped);
        assertThat(job.allocationReplicas()).isEqualTo(before);
    }

    private Job job(Instant lastChange) {
        Job job = Job.create("s", "team-a", Engine.spark, 1, 1, 1_000, now, "q.sql", new byte[] {1}, 10, Phase.running, 4);
        job.setLastAllocationChangeAt(lastChange);
        return job;
    }
}
