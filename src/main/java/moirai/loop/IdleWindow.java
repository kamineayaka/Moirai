package moirai.loop;

import moirai.model.Sample;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

public final class IdleWindow {
    private IdleWindow() {
    }

    public static boolean exceeded(
            List<Sample> samples,
            int allocationReplicas,
            double podCpu,
            long podMemory,
            Instant now,
            Duration window) {
        if (allocationReplicas <= 0 || samples.isEmpty()) {
            return false;
        }
        List<Sample> ordered = new ArrayList<>(samples);
        ordered.sort(Comparator.comparing(Sample::at));
        Instant streakStart = null;
        for (Sample sample : ordered) {
            if (belowHalf(sample.cpuUsage(), sample.memoryWorkingSetBytes(), allocationReplicas, podCpu, podMemory)) {
                if (streakStart == null) {
                    streakStart = sample.at();
                }
            } else {
                streakStart = null;
            }
        }
        if (streakStart == null) {
            return false;
        }
        return Duration.between(streakStart, now).compareTo(window) > 0;
    }

    public static boolean belowHalf(
            double cpuUsage,
            long memoryWorkingSetBytes,
            int allocationReplicas,
            double podCpu,
            long podMemory) {
        double allocationCpu = allocationReplicas * podCpu;
        double allocationMemory = allocationReplicas * (double) podMemory;
        return cpuUsage < allocationCpu / 2.0 && memoryWorkingSetBytes < allocationMemory / 2.0;
    }

    public static boolean cpuLowMemoryNot(
            double cpuUsage,
            long memoryWorkingSetBytes,
            int allocationReplicas,
            double podCpu,
            long podMemory) {
        double allocationCpu = allocationReplicas * podCpu;
        double allocationMemory = allocationReplicas * (double) podMemory;
        boolean cpuLow = cpuUsage < allocationCpu / 2.0;
        boolean memoryLow = memoryWorkingSetBytes < allocationMemory / 2.0;
        return cpuLow && !memoryLow;
    }
}
