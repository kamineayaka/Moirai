package moirai.spark;

import java.util.Map;

public final class MapSparkConf implements SparkConfView {
    private final Map<String, String> values;

    public MapSparkConf(Map<String, String> values) {
        this.values = Map.copyOf(values);
    }

    public static MapSparkConf required() {
        return new MapSparkConf(SparkDriverSettings.requiredConf());
    }

    @Override
    public boolean dynamicAllocationEnabled() {
        return flag(SparkDriverSettings.DYNAMIC_ALLOCATION_ENABLED);
    }

    @Override
    public boolean decommissionEnabled() {
        return flag(SparkDriverSettings.DECOMMISSION_ENABLED);
    }

    @Override
    public boolean shuffleTrackingEnabled() {
        return flag(SparkDriverSettings.SHUFFLE_TRACKING_ENABLED);
    }

    private boolean flag(String key) {
        return Boolean.parseBoolean(values.get(key));
    }
}
