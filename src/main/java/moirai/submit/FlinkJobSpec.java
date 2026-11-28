package moirai.submit;

public record FlinkJobSpec(
        String jobId,
        String tenant,
        String artifactFileName,
        byte[] artifact,
        int parallelism,
        double requestCpu,
        double limitCpu,
        long requestMemory,
        long limitMemory,
        String weightAnnotation,
        double weight) implements JobSpec {
}
