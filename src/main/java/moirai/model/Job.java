package moirai.model;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

public final class Job {
    public static final int REQUEST_REPLICAS = 1;

    private final String id;
    private final String tenant;
    private final Engine engine;
    private final double weight;
    private final double podCpu;
    private final long podMemory;
    private final Instant submittedAt;
    private final String scriptFileName;
    private final byte[] script;

    private int allocationReplicas;
    private int limitReplicas;
    private Phase phase;
    private final List<Sample> samples = new ArrayList<>();
    private Instant lastAllocationChangeAt;
    private Double usageCpu;
    private Long usageMemory;
    private Long consumerLag;
    private SparkObservation spark;
    private FlinkObservation flink;

    private Job(
            String id,
            String tenant,
            Engine engine,
            double weight,
            double podCpu,
            long podMemory,
            Instant submittedAt,
            String scriptFileName,
            byte[] script,
            int allocationReplicas,
            int limitReplicas,
            Phase phase) {
        this.id = id;
        this.tenant = tenant;
        this.engine = engine;
        this.weight = weight;
        this.podCpu = podCpu;
        this.podMemory = podMemory;
        this.submittedAt = submittedAt;
        this.scriptFileName = scriptFileName;
        this.script = script == null ? new byte[0] : script.clone();
        this.allocationReplicas = allocationReplicas;
        this.limitReplicas = limitReplicas;
        this.phase = phase;
    }

    public static Job create(
            String id,
            String tenant,
            Engine engine,
            double weight,
            double podCpu,
            long podMemory,
            Instant submittedAt,
            String scriptFileName,
            byte[] script,
            int limitReplicas,
            Phase phase,
            int allocationReplicas) {
        return new Job(
                id,
                tenant,
                engine,
                weight,
                podCpu,
                podMemory,
                submittedAt,
                scriptFileName,
                script,
                allocationReplicas,
                limitReplicas,
                phase);
    }

    public static Job restored(ManagedWorkload workload) {
        return new Job(
                workload.id(),
                workload.tenant(),
                workload.engine(),
                workload.weight(),
                workload.podCpu(),
                workload.podMemory(),
                workload.submittedAt(),
                "",
                new byte[0],
                workload.phase() == Phase.running ? workload.replicas() : 0,
                workload.limitReplicas(),
                workload.phase());
    }

    public String id() {
        return id;
    }

    public String tenant() {
        return tenant;
    }

    public Engine engine() {
        return engine;
    }

    public double weight() {
        return weight;
    }

    public double podCpu() {
        return podCpu;
    }

    public long podMemory() {
        return podMemory;
    }

    public int requestReplicas() {
        return REQUEST_REPLICAS;
    }

    public int allocationReplicas() {
        return allocationReplicas;
    }

    public int limitReplicas() {
        return limitReplicas;
    }

    public Phase phase() {
        return phase;
    }

    public Instant submittedAt() {
        return submittedAt;
    }

    public String scriptFileName() {
        return scriptFileName;
    }

    public byte[] script() {
        return script.clone();
    }

    public Instant lastAllocationChangeAt() {
        return lastAllocationChangeAt;
    }

    public Double usageCpu() {
        return usageCpu;
    }

    public Long usageMemory() {
        return usageMemory;
    }

    public Long consumerLag() {
        return consumerLag;
    }

    public SparkObservation spark() {
        return spark;
    }

    public FlinkObservation flink() {
        return flink;
    }

    public Observation latestObservation() {
        if (usageCpu == null && spark == null && flink == null) {
            return null;
        }
        return new Observation(
                id,
                samples(),
                usageMemory == null ? 0L : usageMemory,
                usageCpu == null ? 0.0 : usageCpu,
                false,
                0,
                spark,
                flink);
    }

    public List<Sample> samples() {
        return List.copyOf(samples);
    }

    public void setLimitReplicas(int limitReplicas) {
        this.limitReplicas = limitReplicas;
    }

    public void markRunning(int allocationReplicas, int limitReplicas) {
        this.phase = Phase.running;
        this.allocationReplicas = allocationReplicas;
        this.limitReplicas = limitReplicas;
    }

    public void addSample(Sample sample) {
        samples.add(sample);
    }

    public void retainSamplesAtOrAfter(Instant cutoff) {
        samples.removeIf(sample -> sample.at().isBefore(cutoff));
    }

    public void recordUsage(double cpuUsage, long memoryWorkingSetBytes) {
        this.usageCpu = cpuUsage;
        this.usageMemory = memoryWorkingSetBytes;
    }

    public void recordObservation(Observation observation) {
        this.usageCpu = observation.cpuUsage();
        this.usageMemory = observation.memoryWorkingSetBytes();
        this.spark = observation.spark();
        this.flink = observation.flink();
        if (observation.flink() != null) {
            this.consumerLag = observation.flink().consumerLag();
        }
    }

    public void setAllocationReplicas(int allocationReplicas) {
        this.allocationReplicas = allocationReplicas;
    }

    public void setLastAllocationChangeAt(Instant at) {
        this.lastAllocationChangeAt = at;
    }
}
