package moirai.submit;

import moirai.model.ClusterCapacity;
import moirai.model.Engine;
import moirai.model.Observation;
import moirai.model.Placement;
import moirai.model.TenantQuota;

import java.util.List;
import java.util.Map;

public record AdmissionRequest(
        String tenant,
        Engine engine,
        double weight,
        double podCpu,
        long podMemory,
        int defaultReplicas,
        double cpuOvercommit,
        TenantQuota quota,
        ClusterCapacity cluster,
        Placement placement,
        List<RunningShare> running,
        Map<String, Observation> observations,
        Long flinkLagThreshold,
        int queuePositionIfRejected) {
}
