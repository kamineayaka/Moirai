package moirai.config;

import moirai.MoiraiApplication;
import moirai.loop.AllocationScheduler;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class MoiraiPropertiesTest {

    @Test
    void defaultsMatchTheSpecifiedNumbers() {
        MoiraiProperties properties = new MoiraiProperties();
        assertThat(properties.getCpuOvercommit()).isEqualTo(1.5);
        assertThat(properties.getSchedulerDelay()).isEqualTo(Duration.ofSeconds(15));
        assertThat(properties.getMetricsTimeout()).isEqualTo(Duration.ofSeconds(3));
        assertThat(properties.getSampleRetention()).isEqualTo(Duration.ofMinutes(5));
        assertThat(properties.getMinSamplesToScaleUp()).isEqualTo(3);
        assertThat(properties.getSparkCooldown()).isEqualTo(Duration.ofSeconds(60));
        assertThat(properties.getFlinkCooldown()).isEqualTo(Duration.ofSeconds(180));
        assertThat(properties.getMemoryPredictionFactor()).isEqualTo(1.2);
        assertThat(properties.getIdleWindow()).isEqualTo(Duration.ofSeconds(60));
        assertThat(properties.getDefaultWeight()).isEqualTo(1);
        assertThat(properties.getPodCpu()).isNull();
        assertThat(properties.getPodMemoryBytes()).isNull();
        assertThat(properties.getDefaultReplicas()).isNull();
        assertThat(properties.getFlinkLagThreshold()).isNull();
        assertThat(properties.getFlinkScaleDownLagThreshold()).isNull();
    }

    @Test
    void schedulerDelayDefaultIsFifteenSeconds() throws Exception {
        Scheduled scheduled = AllocationScheduler.class.getMethod("tick").getAnnotation(Scheduled.class);
        assertThat(scheduled.fixedDelayString()).contains("15000");
        assertThat(MoiraiApplication.class.getAnnotation(SpringBootApplication.class)).isNotNull();
        assertThat(MoiraiApplication.class.getAnnotation(EnableScheduling.class)).isNotNull();
    }
}
