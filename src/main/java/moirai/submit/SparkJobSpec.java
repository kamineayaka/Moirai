package moirai.submit;

public record SparkJobSpec(
        String jobId,
        String tenant,
        String scriptFileName,
        byte[] script,
        int executorInstances,
        double requestCpu,
        double limitCpu,
        long requestMemory,
        long limitMemory,
        boolean dynamicAllocationEnabled,
        boolean decommissionEnabled,
        boolean shuffleTrackingEnabled,
        boolean driverPluginRequested,
        String driverPluginClass,
        String image,
        String weightAnnotation,
        double weight) implements JobSpec {
}
