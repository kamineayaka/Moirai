package moirai.loop;

import java.time.Duration;

public record PolicySettings(
        double cpuOvercommit,
        double memoryPredictionFactor,
        int minSamplesToScaleUp,
        Duration sampleRetention,
        Duration sparkCooldown,
        Duration flinkCooldown,
        Duration idleWindow,
        Long flinkLagThreshold,
        Long flinkScaleDownLagThreshold) {

    public PolicySettings withThresholds(Long lagThreshold, Long scaleDownLagThreshold) {
        return new PolicySettings(
                cpuOvercommit,
                memoryPredictionFactor,
                minSamplesToScaleUp,
                sampleRetention,
                sparkCooldown,
                flinkCooldown,
                idleWindow,
                lagThreshold,
                scaleDownLagThreshold);
    }
}
