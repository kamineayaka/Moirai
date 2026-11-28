package moirai.web;

import com.fasterxml.jackson.annotation.JsonInclude;
import moirai.model.Engine;
import moirai.model.Phase;

public record JobStatus(
        String id,
        String tenant,
        Engine engine,
        double weight,
        int requestReplicas,
        int allocationReplicas,
        int limitReplicas,
        Double usageCpu,
        Long usageMemory,
        Phase phase,
        @JsonInclude(JsonInclude.Include.NON_NULL) Integer queuePosition) {
}
