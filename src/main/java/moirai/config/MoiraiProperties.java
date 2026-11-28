package moirai.config;

import moirai.loop.PolicySettings;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

@ConfigurationProperties(prefix = "moirai")
public class MoiraiProperties {
    private double cpuOvercommit = 1.5;
    private long schedulerDelayMs = 15_000L;
    private Duration metricsTimeout = Duration.ofSeconds(3);
    private Duration sampleRetention = Duration.ofMinutes(5);
    private int minSamplesToScaleUp = 3;
    private Duration sparkCooldown = Duration.ofSeconds(60);
    private Duration flinkCooldown = Duration.ofSeconds(180);
    private double memoryPredictionFactor = 1.2;
    private Duration idleWindow = Duration.ofSeconds(60);
    private double defaultWeight = 1.0;

    private Double podCpu;
    private Long podMemoryBytes;
    private Integer defaultReplicas;
    private Long flinkLagThreshold;
    private Long flinkScaleDownLagThreshold;

    public double getCpuOvercommit() {
        return cpuOvercommit;
    }

    public void setCpuOvercommit(double cpuOvercommit) {
        this.cpuOvercommit = cpuOvercommit;
    }

    public long getSchedulerDelayMs() {
        return schedulerDelayMs;
    }

    public void setSchedulerDelayMs(long schedulerDelayMs) {
        this.schedulerDelayMs = schedulerDelayMs;
    }

    public Duration getSchedulerDelay() {
        return Duration.ofMillis(schedulerDelayMs);
    }

    public Duration getMetricsTimeout() {
        return metricsTimeout;
    }

    public void setMetricsTimeout(Duration metricsTimeout) {
        this.metricsTimeout = metricsTimeout;
    }

    public Duration getSampleRetention() {
        return sampleRetention;
    }

    public void setSampleRetention(Duration sampleRetention) {
        this.sampleRetention = sampleRetention;
    }

    public int getMinSamplesToScaleUp() {
        return minSamplesToScaleUp;
    }

    public void setMinSamplesToScaleUp(int minSamplesToScaleUp) {
        this.minSamplesToScaleUp = minSamplesToScaleUp;
    }

    public Duration getSparkCooldown() {
        return sparkCooldown;
    }

    public void setSparkCooldown(Duration sparkCooldown) {
        this.sparkCooldown = sparkCooldown;
    }

    public Duration getFlinkCooldown() {
        return flinkCooldown;
    }

    public void setFlinkCooldown(Duration flinkCooldown) {
        this.flinkCooldown = flinkCooldown;
    }

    public double getMemoryPredictionFactor() {
        return memoryPredictionFactor;
    }

    public void setMemoryPredictionFactor(double memoryPredictionFactor) {
        this.memoryPredictionFactor = memoryPredictionFactor;
    }

    public Duration getIdleWindow() {
        return idleWindow;
    }

    public void setIdleWindow(Duration idleWindow) {
        this.idleWindow = idleWindow;
    }

    public double getDefaultWeight() {
        return defaultWeight;
    }

    public void setDefaultWeight(double defaultWeight) {
        this.defaultWeight = defaultWeight;
    }

    public Double getPodCpu() {
        return podCpu;
    }

    public void setPodCpu(Double podCpu) {
        this.podCpu = podCpu;
    }

    public Long getPodMemoryBytes() {
        return podMemoryBytes;
    }

    public void setPodMemoryBytes(Long podMemoryBytes) {
        this.podMemoryBytes = podMemoryBytes;
    }

    public Integer getDefaultReplicas() {
        return defaultReplicas;
    }

    public void setDefaultReplicas(Integer defaultReplicas) {
        this.defaultReplicas = defaultReplicas;
    }

    public Long getFlinkLagThreshold() {
        return flinkLagThreshold;
    }

    public void setFlinkLagThreshold(Long flinkLagThreshold) {
        this.flinkLagThreshold = flinkLagThreshold;
    }

    public Long getFlinkScaleDownLagThreshold() {
        return flinkScaleDownLagThreshold;
    }

    public void setFlinkScaleDownLagThreshold(Long flinkScaleDownLagThreshold) {
        this.flinkScaleDownLagThreshold = flinkScaleDownLagThreshold;
    }

    public PolicySettings policySettings() {
        return new PolicySettings(
                cpuOvercommit,
                memoryPredictionFactor,
                minSamplesToScaleUp,
                sampleRetention,
                sparkCooldown,
                flinkCooldown,
                idleWindow,
                flinkLagThreshold,
                flinkScaleDownLagThreshold);
    }
}
