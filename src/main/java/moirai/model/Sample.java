package moirai.model;

import java.time.Instant;

public record Sample(Instant at, long memoryWorkingSetBytes, double cpuUsage) {
}
