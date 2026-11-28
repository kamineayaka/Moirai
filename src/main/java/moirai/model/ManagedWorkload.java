package moirai.model;

import java.time.Instant;

public record ManagedWorkload(
        String id,
        String tenant,
        Engine engine,
        double weight,
        double podCpu,
        long podMemory,
        int replicas,
        int limitReplicas,
        Phase phase,
        Instant submittedAt) {
}
