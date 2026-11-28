package moirai.loop;

import moirai.model.ClusterCapacity;
import moirai.model.Observation;
import moirai.model.TenantQuota;

import java.time.Instant;
import java.util.List;
import java.util.Map;

public record PolicyRequest(
        List<PolicyJob> jobs,
        Map<String, Observation> observations,
        Map<String, TenantQuota> quotas,
        ClusterCapacity cluster,
        PolicySettings settings,
        Instant now,
        boolean memoryPressure,
        Integer schedulableReplicas) {
}
