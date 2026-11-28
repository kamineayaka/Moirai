package moirai.web;

import com.fasterxml.jackson.annotation.JsonProperty;

public record TenantStatus(
        String name,
        double quotaCpu,
        long quotaMemory,
        @JsonProperty("Qcpu") double qCpu,
        @JsonProperty("Qmemory") long qMemory) {
}
