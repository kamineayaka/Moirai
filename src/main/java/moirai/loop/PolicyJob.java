package moirai.loop;

import moirai.model.Engine;
import moirai.model.Job;
import moirai.model.Sample;

import java.time.Instant;
import java.util.List;

public record PolicyJob(
        String id,
        String tenant,
        Engine engine,
        double weight,
        double podCpu,
        long podMemory,
        int requestReplicas,
        int allocationReplicas,
        int limitReplicas,
        Instant submittedAt,
        Instant lastAllocationChangeAt,
        List<Sample> samples) {

    public static PolicyJob from(Job job) {
        return new PolicyJob(
                job.id(),
                job.tenant(),
                job.engine(),
                job.weight(),
                job.podCpu(),
                job.podMemory(),
                job.requestReplicas(),
                job.allocationReplicas(),
                job.limitReplicas(),
                job.submittedAt(),
                job.lastAllocationChangeAt(),
                job.samples());
    }
}
