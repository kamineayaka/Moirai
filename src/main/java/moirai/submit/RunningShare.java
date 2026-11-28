package moirai.submit;

import moirai.model.Engine;
import moirai.model.Job;

public record RunningShare(
        String id,
        String tenant,
        Engine engine,
        double weight,
        double podCpu,
        long podMemory,
        int requestReplicas,
        int allocationReplicas) {

    public static RunningShare from(Job job) {
        return new RunningShare(
                job.id(),
                job.tenant(),
                job.engine(),
                job.weight(),
                job.podCpu(),
                job.podMemory(),
                job.requestReplicas(),
                job.allocationReplicas());
    }
}
