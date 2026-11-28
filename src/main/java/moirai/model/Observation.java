package moirai.model;

import java.util.List;

public record Observation(
        String jobId,
        List<Sample> samples,
        long memoryWorkingSetBytes,
        double cpuUsage,
        boolean memoryPressure,
        int schedulableReplicas,
        SparkObservation spark,
        FlinkObservation flink) {
}
