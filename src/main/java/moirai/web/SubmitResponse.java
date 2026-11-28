package moirai.web;

import com.fasterxml.jackson.annotation.JsonInclude;
import moirai.model.Phase;

public record SubmitResponse(
        String jobId,
        Phase phase,
        Integer initialReplicas,
        int limitReplicas,
        @JsonInclude(JsonInclude.Include.NON_NULL) Integer queuePosition) {
}
