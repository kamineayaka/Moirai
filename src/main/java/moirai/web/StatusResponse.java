package moirai.web;

import java.util.List;

public record StatusResponse(List<TenantStatus> tenants, List<JobStatus> jobs) {
}
