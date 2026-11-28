package moirai.k8s;

import moirai.model.ClusterCapacity;
import moirai.model.TenantQuota;

public final class ResourceFormula {
    private ResourceFormula() {
    }

    public static double capacityCpuEffective(double capacityCpu, double cpuOvercommit) {
        return capacityCpu * cpuOvercommit;
    }

    public static double qCpu(double quotaCpu, double capacityCpu, double cpuOvercommit) {
        return Math.min(quotaCpu, capacityCpuEffective(capacityCpu, cpuOvercommit));
    }

    public static long qMemory(long quotaMemory, long capacityMemory) {
        return Math.min(quotaMemory, capacityMemory);
    }

    public static int limitReplicas(double qCpu, long qMemory, double podCpu, long podMemory) {
        if (!(podCpu > 0) || podMemory <= 0) {
            throw new IllegalArgumentException("podCpu and podMemory must be positive");
        }
        int byCpu = (int) Math.floor(qCpu / podCpu);
        int byMemory = (int) (qMemory / podMemory);
        return Math.min(byCpu, byMemory);
    }

    public static int limitFor(
            TenantQuota quota,
            ClusterCapacity cluster,
            double cpuOvercommit,
            double podCpu,
            long podMemory) {
        return limitReplicas(
                qCpu(quota.quotaCpu(), cluster.capacityCpu(), cpuOvercommit),
                qMemory(quota.quotaMemory(), cluster.capacityMemory()),
                podCpu,
                podMemory);
    }

    public static int clamp(int value, int min, int max) {
        int upper = Math.max(min, max);
        return Math.max(min, Math.min(upper, value));
    }
}
