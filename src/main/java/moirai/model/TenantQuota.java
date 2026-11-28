package moirai.model;

public record TenantQuota(String name, double quotaCpu, long quotaMemory) {
}
