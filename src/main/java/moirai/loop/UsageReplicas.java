package moirai.loop;

public final class UsageReplicas {
    private UsageReplicas() {
    }

    public static int fromUsage(double usageCpu, long usageMemory, double podCpu, long podMemory) {
        if (!(podCpu > 0) || podMemory <= 0) {
            throw new IllegalArgumentException("podCpu and podMemory must be positive");
        }
        double cpuPods = usageCpu / podCpu;
        double memoryPods = usageMemory / (double) podMemory;
        double higher = Math.max(cpuPods, memoryPods);
        if (higher <= 0) {
            return 0;
        }
        return (int) Math.ceil(higher);
    }
}
