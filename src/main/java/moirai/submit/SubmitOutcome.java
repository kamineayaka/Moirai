package moirai.submit;

import moirai.model.Phase;

public record SubmitOutcome(int status, String error, Accepted accepted) {

    public record Accepted(String jobId, Phase phase, Integer initialReplicas, int limitReplicas, Integer queuePosition) {
    }

    public static SubmitOutcome ok(Accepted accepted) {
        return new SubmitOutcome(202, null, accepted);
    }

    public static SubmitOutcome error(int status, String error) {
        return new SubmitOutcome(status, error, null);
    }
}
