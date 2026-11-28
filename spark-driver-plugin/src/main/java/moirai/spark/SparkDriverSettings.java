package moirai.spark;

import java.util.Map;

public final class SparkDriverSettings {
    public static final String PLUGINS = "spark.plugins";
    public static final String DYNAMIC_ALLOCATION_ENABLED = "spark.dynamicAllocation.enabled";
    public static final String SHUFFLE_TRACKING_ENABLED = "spark.dynamicAllocation.shuffleTracking.enabled";
    public static final String DECOMMISSION_ENABLED = "spark.decommission.enabled";

    private SparkDriverSettings() {
    }

    public static Map<String, String> requiredConf() {
        return Map.of(
                DYNAMIC_ALLOCATION_ENABLED, "false",
                SHUFFLE_TRACKING_ENABLED, "true",
                DECOMMISSION_ENABLED, "true");
    }

    public static String violation(SparkConfView conf) {
        if (conf.dynamicAllocationEnabled()) {
            return DYNAMIC_ALLOCATION_ENABLED + " must be false";
        }
        if (!conf.decommissionEnabled()) {
            return DECOMMISSION_ENABLED + " must be true";
        }
        if (!conf.shuffleTrackingEnabled()) {
            return SHUFFLE_TRACKING_ENABLED + " must be true";
        }
        return null;
    }
}
