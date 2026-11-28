package moirai.submit;

import moirai.model.Engine;
import moirai.model.Job;
import moirai.spark.MoiraiDriverPlugin;

public final class ResourceBuilder {

    public JobSpec build(Job job, int replicas) {
        if (job.engine() == Engine.spark) {
            return new SparkJobSpec(
                    job.id(),
                    job.tenant(),
                    job.scriptFileName(),
                    job.script(),
                    replicas,
                    job.podCpu(),
                    job.podCpu(),
                    job.podMemory(),
                    job.podMemory(),
                    false,
                    true,
                    true,
                    true,
                    MoiraiDriverPlugin.CLASS_NAME,
                    SparkApplicationImage.NAME,
                    AllocationAnnotations.WEIGHT,
                    job.weight());
        }
        return new FlinkJobSpec(
                job.id(),
                job.tenant(),
                job.scriptFileName(),
                job.script(),
                replicas,
                job.podCpu(),
                job.podCpu(),
                job.podMemory(),
                job.podMemory(),
                AllocationAnnotations.WEIGHT,
                job.weight());
    }
}
