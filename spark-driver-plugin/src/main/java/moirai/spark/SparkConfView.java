package moirai.spark;

public interface SparkConfView {
    boolean dynamicAllocationEnabled();

    boolean decommissionEnabled();

    boolean shuffleTrackingEnabled();
}
